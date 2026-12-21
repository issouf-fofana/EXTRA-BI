// ====================================================================================
//  ASTEN PROSUMA — Pull FULL + protection anti-doublon
//  ★ VERSION MERGE 2 APIs — pull parallèle /export/ + /api/, LEFT JOIN en mémoire
//
//  Sources :
//    /api/supplier_order/export/  → ShopReference, dates, SupplierName (source de vérité)
//    /api/supplier_order/         → SupplierCode (enrichissement)
//
//  Stratégie : pour chaque instance, les 2 endpoints sont pull EN PARALLÈLE,
//              puis LEFT JOIN sur "reference". On garde 100% des cmds de /export/.
//
//  AVANT LE 1er RUN :
//    1. Exécuter 11_DDL_MERGE.sql (DROP + CREATE STG)
//    2. Coller ce code dans le Script Task de STG_ASTEN_SUPPLIER_ORDERS.dtsx
// ====================================================================================
#region Namespaces
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.SqlClient;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Web.Script.Serialization;
using Microsoft.SqlServer.Dts.Runtime;
#endregion

namespace ST_ProsumaPullFull
{
    [Microsoft.SqlServer.Dts.Tasks.ScriptTask.SSISScriptTaskEntryPointAttribute]
    public partial class ScriptMain : Microsoft.SqlServer.Dts.Tasks.ScriptTask.VSTARTScriptObjectModelBase
    {
        const string API_TARGET = "SUPPLIER_ORDERS";

        // ============================================================================
        // PARAMÈTRES
        // ============================================================================
        const string CONN_STR =
            "Server=PRODEVETLSQL;Database=DW_STAGE;User Id=DWSQLUSER;Password=Tr0p-S1mple;" +
            "Encrypt=True;TrustServerCertificate=True;Application Name=AstenPullFull;";

        const string API_BASE_TEMPLATE = "https://pos{0}-prod-prosuma.prosuma.pos";

        // 2 endpoints
        const string PATH_EXPORT = "/api/supplier_order/export/";   // léger, contient ShopReference
        const string PATH_RICH = "/api/supplier_order/";          // riche, contient SupplierCode

        const string API_USER_MAIN = "RAMIAN";
        const string API_PWD_MAIN = "Gk3h34A2UEJ";

        const int INSTANCES = 18;
        const int INST_PARALLEL = 6;
        const int PAGE_SIZE_EXPORT = 1000;   // /export/ supporte gros pages
        const int PAGE_SIZE_RICH = 250;    // /api/ par défaut 250
        const int FLUSH_SIZE = 5000;

        const int HTTP_TIMEOUT_SEC = 90;
        const int MAX_RETRY = 5;

        // ★ Instances à skipper (auth invalide, magasin pas démarré, etc.)
        //   Ajouter ou retirer simplement les numéros d'instance ici.
        static readonly HashSet<int> SKIP_INSTANCES = new HashSet<int>
        {
            4,   // HTTP 401 — instance non accessible avec les credentials actuels
        };

        // ★ Seuil d'alerte : si /api/ retourne > /export/ × ce facteur, on warn.
        //   Exemple : si export=100 et rich=200 (ratio 2.0), warning.
        //   Mettre à 0 pour désactiver l'alerte.
        const double ALERT_RICH_VS_EXPORT_RATIO = 1.5;
        const int ALERT_MIN_DELTA = 100;   // ne pas alerter si delta < 100

        // Staging table
        const string STG_TABLE = "asten_supplier_orders";

        // Business key
        static readonly string[] BUSINESS_KEY = { "Reference", "ShopReference" };

        // ============================================================================
        // ÉTAT GLOBAL
        // ============================================================================
        readonly string _runId = Guid.NewGuid().ToString("N");
        CancellationTokenSource _cts;
        ConcurrentBag<InstanceStat> _stats;
        long _totalRecords = 0;
        long _totalEnriched = 0;
        long _totalNotEnriched = 0;

        // ============================================================================
        // ENTRY POINT
        // ============================================================================
        public void Main()
        {
            ServicePointManager.SecurityProtocol =
                SecurityProtocolType.Tls12 | (SecurityProtocolType)12288;
            ServicePointManager.DefaultConnectionLimit = 200;
            ServicePointManager.Expect100Continue = false;
            ServicePointManager.UseNagleAlgorithm = false;

            _cts = new CancellationTokenSource();
            _stats = new ConcurrentBag<InstanceStat>();

            try
            {
                FireInfo(string.Format("=== ASTEN PULL MERGE 2 APIs | RunId={0} ===", _runId));

                EnsureInfraTables();

                if (!StagingIsAbsorbed(STG_TABLE))
                {
                    FireError(string.Format(
                        "ABORT : la STG {0} contient encore les données du run précédent " +
                        "(non-absorbée par l'ODS). Lancer d'abord l'ODS, puis relancer ce STG.",
                        STG_TABLE));
                    Dts.TaskResult = (int)ScriptResults.Failure;
                    return;
                }

                var sw = System.Diagnostics.Stopwatch.StartNew();

                ExecSql(string.Format(
                    "IF OBJECT_ID('dbo.{0}') IS NOT NULL TRUNCATE TABLE dbo.{0}", STG_TABLE));
                FireInfo("STG tronquée : dbo." + STG_TABLE);

                Parallel.For(1, INSTANCES + 1,
                    new ParallelOptions
                    {
                        MaxDegreeOfParallelism = INST_PARALLEL,
                        CancellationToken = _cts.Token
                    },
                    instance =>
                    {
                        // ★ Skip explicite des instances configurées
                        if (SKIP_INSTANCES.Contains(instance))
                        {
                            FireInfo(string.Format("  pos{0} : SKIP (configuré dans SKIP_INSTANCES)", instance));
                            _stats.Add(new InstanceStat { Instance = instance, Skipped = true });
                            return;
                        }

                        try
                        {
                            var stat = FetchAndMergeInstance(instance);
                            Interlocked.Add(ref _totalRecords, stat.Records);
                            Interlocked.Add(ref _totalEnriched, stat.Enriched);
                            Interlocked.Add(ref _totalNotEnriched, stat.NotEnriched);
                            _stats.Add(stat);
                        }
                        catch (OperationCanceledException) { throw; }
                        catch (Exception ex)
                        {
                            FireWarning(string.Format("  pos{0} ERR : {1}", instance, ex.Message));
                            _stats.Add(new InstanceStat { Instance = instance, Failed = true });
                        }
                    });

                int finalCount = DeduplicateStagingTable();
                MarkStagingLoaded(STG_TABLE, finalCount);

                sw.Stop();
                DisplaySummary(finalCount, sw.Elapsed);

                Dts.TaskResult = (int)ScriptResults.Success;
            }
            catch (Exception ex)
            {
                FireError("FATAL : " + ex.Message + "\n" + ex.StackTrace);
                Dts.TaskResult = (int)ScriptResults.Failure;
            }
            finally
            {
                if (_cts != null) _cts.Dispose();
            }
        }

        // ============================================================================
        // FETCH UNE INSTANCE — pull parallèle + merge LEFT JOIN
        // ============================================================================
        // Construit la clé composite normalisée (Reference + SupplierName).
        // Normalisation : Trim + UPPER + remplace espaces multiples → 1 espace.
        // Ainsi "EUROLAIT  S.A " et "eurolait s.a" matchent.
        static string BuildRichKey(string reference, string supplierName)
        {
            string r = string.IsNullOrEmpty(reference) ? "" : reference.Trim();
            string s = string.IsNullOrEmpty(supplierName) ? "" : supplierName.Trim();
            // collapse spaces
            while (s.IndexOf("  ", StringComparison.Ordinal) >= 0) s = s.Replace("  ", " ");
            return r + "|" + s.ToUpperInvariant();
        }

        InstanceStat FetchAndMergeInstance(int instance)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            string baseUrl = string.Format(API_BASE_TEMPLATE, instance);
            string auth = Convert.ToBase64String(
                Encoding.ASCII.GetBytes(API_USER_MAIN + ":" + API_PWD_MAIN));

            // --- 1. Pull les 2 endpoints EN PARALLÈLE ---
            // ★ Utilisation explicite de System.Threading.Tasks.Task pour éviter
            //   l'ambiguïté avec Microsoft.SqlServer.Dts.Runtime.Task.
            System.Threading.Tasks.Task<List<Dictionary<string, object>>> taskExport =
                System.Threading.Tasks.Task.Run(() =>
                    FetchAllPages(baseUrl + PATH_EXPORT, PAGE_SIZE_EXPORT, auth, instance, "EXPORT"));
            System.Threading.Tasks.Task<List<Dictionary<string, object>>> taskRich =
                System.Threading.Tasks.Task.Run(() =>
                    FetchAllPages(baseUrl + PATH_RICH, PAGE_SIZE_RICH, auth, instance, "RICH"));

            try
            {
                System.Threading.Tasks.Task.WaitAll(
                    new System.Threading.Tasks.Task[] { taskExport, taskRich },
                    _cts.Token);
            }
            catch (AggregateException ae)
            {
                throw ae.InnerException ?? ae;
            }

            List<Dictionary<string, object>> recordsExport = taskExport.Result;
            List<Dictionary<string, object>> recordsRich = taskRich.Result;

            // --- 2. Indexer /api/ (rich) par (reference + supplier_name) pour lookup O(1) ---
            //     Pourquoi clé composite ? Car /api/ peut retourner plusieurs records avec
            //     la même reference (1 par magasin) avec des supplier différents.
            //     /export/ et /api/ partagent (reference, supplier_name) comme clé fiable.
            //     (cas de doublons sur la même clé : on garde le premier rencontré)
            var richIndex = new Dictionary<string, Dictionary<string, object>>(
                StringComparer.OrdinalIgnoreCase);
            foreach (var r in recordsRich)
            {
                string refStr = J.RawStr(r, "reference");
                if (string.IsNullOrEmpty(refStr)) continue;

                // Récupère supplier.name (objet imbriqué)
                string suppName = null;
                object supObj;
                if (r.TryGetValue("supplier", out supObj) && supObj != null)
                {
                    var nested = supObj as Dictionary<string, object>;
                    if (nested != null)
                    {
                        object nameObj;
                        if (nested.TryGetValue("name", out nameObj) && nameObj != null)
                            suppName = nameObj.ToString();
                    }
                }

                string key = BuildRichKey(refStr, suppName);
                if (!richIndex.ContainsKey(key))
                    richIndex[key] = r;
            }

            // --- 3. Merge LEFT JOIN sur reference + flush par batch ---
            int total = 0;
            int enriched = 0;
            int notEnriched = 0;

            using (var conn = OpenSql())
            using (var dtTemplate = CreateTemplate())
            {
                var buffer = new List<MergedRow>(FLUSH_SIZE + PAGE_SIZE_EXPORT);

                foreach (var exp in recordsExport)
                {
                    string refStr = J.RawStr(exp, "reference");
                    string suppName = J.RawStr(exp, "supplier__name");
                    string key = BuildRichKey(refStr, suppName);

                    Dictionary<string, object> rich = null;
                    bool hasRich = !string.IsNullOrEmpty(refStr) && richIndex.TryGetValue(key, out rich);

                    buffer.Add(new MergedRow { Export = exp, Rich = rich });
                    if (hasRich) enriched++; else notEnriched++;

                    if (buffer.Count >= FLUSH_SIZE)
                    {
                        total += FlushBuffer(buffer, instance, conn, dtTemplate);
                        buffer.Clear();
                    }
                }

                if (buffer.Count > 0)
                    total += FlushBuffer(buffer, instance, conn, dtTemplate);
            }

            sw.Stop();

            // --- 4. Logs ---
            // ★ On stocke les .Count dans des int explicites pour éviter que le
            //   compilateur SSIS interprète .Count comme un groupe de méthodes
            //   (conflit potentiel avec System.Linq.Enumerable.Count<T>()).
            int exportCount = recordsExport.Count;
            int richCount = recordsRich.Count;

            FireInfo(string.Format(
                "  pos{0} : {1:N0} cmds (export={2:N0}, rich={3:N0}, enrichies={4:N0}, sans SupplierCode={5:N0}) [{6:F1} min]",
                instance, total, exportCount, richCount, enriched, notEnriched,
                sw.Elapsed.TotalMinutes));

            // Alerte si volumétrie suspecte (commandes sans SupplierCode)
            if (exportCount > 100 && notEnriched > exportCount * 0.05)
            {
                FireWarning(string.Format(
                    "pos{0} : {1:N0} commandes ({2:F1}%) sans SupplierCode — volumétrie inhabituelle, vérifier l'API riche.",
                    instance, notEnriched, (double)notEnriched * 100.0 / exportCount));
            }

            // ★ Alerte écart /api/ >> /export/ : signal de cmds potentiellement perdues
            //    (cas pos12/pos13 où export=0 mais rich=1000+)
            if (ALERT_RICH_VS_EXPORT_RATIO > 0)
            {
                int delta = richCount - exportCount;
                bool ratioExceeded = exportCount == 0
                    ? richCount >= ALERT_MIN_DELTA
                    : richCount > exportCount * ALERT_RICH_VS_EXPORT_RATIO;

                if (delta >= ALERT_MIN_DELTA && ratioExceeded)
                {
                    FireWarning(string.Format(
                        "pos{0} : /api/ retourne {1:N0} cmds mais /export/ seulement {2:N0} (delta=+{3:N0}). " +
                        "Possible perte de commandes — investiguer /export/ sur cette instance.",
                        instance, richCount, exportCount, delta));
                }
            }

            return new InstanceStat
            {
                Instance = instance,
                Records = total,
                Enriched = enriched,
                NotEnriched = notEnriched,
                DurationSec = sw.Elapsed.TotalSeconds
            };
        }

        // ============================================================================
        // FETCH ALL PAGES — récupère TOUTES les pages d'un endpoint
        // ============================================================================
        List<Dictionary<string, object>> FetchAllPages(
            string apiUrl, int pageSize, string auth, int instance, string label)
        {
            var allRecords = new List<Dictionary<string, object>>(2048);

            var first = FetchPage(apiUrl, pageSize, 1, auth, instance, label);
            if (first == null || first.Records.Count == 0) return allRecords;
            allRecords.AddRange(first.Records);

            int finalPage = first.FinalPage;
            long totalCount = first.Count;

            if (finalPage <= 0 && first.Records.Count >= pageSize)
            {
                FireWarning(string.Format("pos{0} [{1}] : final_page absent et page 1 pleine !",
                    instance, label));
            }

            for (int p = 2; p <= finalPage; p++)
            {
                _cts.Token.ThrowIfCancellationRequested();
                var pr = FetchPage(apiUrl, pageSize, p, auth, instance, label);
                if (pr != null) allRecords.AddRange(pr.Records);
            }

            if (totalCount > 0 && allRecords.Count < totalCount * 0.95)
            {
                FireWarning(string.Format(
                    "pos{0} [{1}] : count API={2}, récupéré={3} (delta={4}).",
                    instance, label, totalCount, allRecords.Count, totalCount - allRecords.Count));
            }

            return allRecords;
        }

        // ============================================================================
        // HTTP FETCH 1 PAGE
        // ============================================================================
        PageResult FetchPage(string apiUrl, int pageSize, int page, string auth, int instance, string label)
        {
            string url = apiUrl + "?page=" + page + "&page_size=" + pageSize;
            var rng = new Random(Guid.NewGuid().GetHashCode());
            Exception lastEx = null;

            for (int attempt = 1; attempt <= MAX_RETRY; attempt++)
            {
                _cts.Token.ThrowIfCancellationRequested();
                try
                {
                    var req = (HttpWebRequest)WebRequest.Create(url);
                    req.Method = "GET";
                    req.Headers.Add("Authorization", "Basic " + auth);
                    req.Headers.Add("Accept-Encoding", "gzip, deflate");
                    req.UserAgent = "AstenPullMerge/1.0 (RunId=" + _runId + ")";
                    req.Timeout = HTTP_TIMEOUT_SEC * 1000;
                    req.ReadWriteTimeout = HTTP_TIMEOUT_SEC * 1000;
                    req.KeepAlive = true;
                    req.AutomaticDecompression = DecompressionMethods.GZip | DecompressionMethods.Deflate;

                    using (var resp = (HttpWebResponse)req.GetResponse())
                    using (var rs = resp.GetResponseStream())
                    using (var sr = new StreamReader(rs, Encoding.UTF8, true, 65536))
                    {
                        return ParsePage(sr.ReadToEnd());
                    }
                }
                catch (WebException wex)
                {
                    lastEx = wex;
                    var resp = wex.Response as HttpWebResponse;
                    int status = resp != null ? (int)resp.StatusCode : 0;

                    if (status == 401 || status == 403)
                    {
                        FireError(string.Format("pos{0} [{1}] p{2} : HTTP {3} (auth) — abandon",
                            instance, label, page, status));
                        throw;
                    }

                    if (status == 404 && page > 1)
                        return new PageResult
                        {
                            Records = new List<Dictionary<string, object>>(),
                            FinalPage = page - 1,
                            Count = 0
                        };

                    if (status == 429 && resp != null)
                    {
                        int waitSec = TryParseRetryAfter(resp.Headers["Retry-After"]);
                        if (waitSec <= 0) waitSec = (int)Math.Min(60, Math.Pow(2, attempt));
                        FireWarning(string.Format("pos{0} [{1}] p{2} : HTTP 429 → attente {3}s",
                            instance, label, page, waitSec));
                        SafeSleep(TimeSpan.FromSeconds(waitSec));
                        continue;
                    }

                    if (attempt < MAX_RETRY)
                    {
                        var delay = ComputeBackoff(attempt, rng);
                        FireWarning(string.Format(
                            "pos{0} [{1}] p{2} attempt {3}/{4} HTTP {5} : {6} — retry {7:F0} ms",
                            instance, label, page, attempt, MAX_RETRY, status, wex.Message,
                            delay.TotalMilliseconds));
                        SafeSleep(delay);
                    }
                }
                catch (IOException ioex)
                {
                    lastEx = ioex;
                    if (attempt < MAX_RETRY) SafeSleep(ComputeBackoff(attempt, rng));
                }
                catch (Exception ex)
                {
                    lastEx = ex;
                    if (attempt < MAX_RETRY) SafeSleep(ComputeBackoff(attempt, rng));
                }
            }

            FireError(string.Format("pos{0} [{1}] p{2} : abandon après {3} tentatives ({4})",
                instance, label, page, MAX_RETRY, lastEx == null ? "?" : lastEx.Message));
            return null;
        }

        TimeSpan ComputeBackoff(int attempt, Random rng)
        {
            double baseMs = 500 * Math.Pow(2, attempt - 1);
            double jitter = rng.NextDouble() * 0.5 * baseMs;
            return TimeSpan.FromMilliseconds(Math.Min(60000, baseMs + jitter));
        }

        void SafeSleep(TimeSpan d)
        {
            if (_cts.Token.WaitHandle.WaitOne(d))
                _cts.Token.ThrowIfCancellationRequested();
        }

        int TryParseRetryAfter(string raw)
        {
            if (string.IsNullOrEmpty(raw)) return 0;
            int sec;
            if (int.TryParse(raw, out sec)) return sec;
            DateTimeOffset dt;
            if (DateTimeOffset.TryParse(raw, CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out dt))
                return Math.Max(0, (int)(dt - DateTimeOffset.UtcNow).TotalSeconds);
            return 0;
        }

        PageResult ParsePage(string json)
        {
            var ser = new JavaScriptSerializer();
            ser.MaxJsonLength = int.MaxValue;
            var data = ser.Deserialize<Dictionary<string, object>>(json);

            var records = new List<Dictionary<string, object>>();
            object resultsObj;
            if (data != null && data.TryGetValue("results", out resultsObj))
            {
                var arr = resultsObj as System.Collections.ArrayList;
                if (arr != null)
                    foreach (var item in arr)
                    {
                        var d = item as Dictionary<string, object>;
                        if (d != null) records.Add(d);
                    }
            }

            int fp = 0;
            object fpObj;
            if (data != null && data.TryGetValue("final_page", out fpObj) && fpObj != null)
                int.TryParse(fpObj.ToString(), out fp);

            long count = 0;
            object countObj;
            if (data != null && data.TryGetValue("count", out countObj) && countObj != null)
                long.TryParse(countObj.ToString(), out count);

            return new PageResult { Records = records, FinalPage = fp, Count = count };
        }

        // ============================================================================
        // FLUSH BUFFER → INSERT WHERE NOT EXISTS
        // ============================================================================
        int FlushBuffer(List<MergedRow> buf, int inst, SqlConnection conn, DataTable dtTemplate)
        {
            var dt = dtTemplate.Clone();
            var now = DateTime.UtcNow;
            FillTable(dt, buf, inst, now);

            int n = dt.Rows.Count;
            if (n == 0) { dt.Dispose(); return 0; }

            string tempName = "##stg_" + STG_TABLE + "_" + inst + "_" +
                              Guid.NewGuid().ToString("N").Substring(0, 8);

            try
            {
                ExecOn(conn, "SELECT TOP 0 * INTO " + tempName + " FROM dbo." + STG_TABLE, 60);

                using (var bulk = new SqlBulkCopy(conn,
                    SqlBulkCopyOptions.TableLock | SqlBulkCopyOptions.UseInternalTransaction, null))
                {
                    bulk.DestinationTableName = tempName;
                    bulk.BatchSize = 5000;
                    bulk.BulkCopyTimeout = 600;
                    bulk.EnableStreaming = true;
                    foreach (DataColumn col in dt.Columns)
                        bulk.ColumnMappings.Add(col.ColumnName, col.ColumnName);
                    bulk.WriteToServer(dt);
                }

                ExecOn(conn, BuildInsertNotExistsSql(tempName), 600);
            }
            finally
            {
                try
                {
                    ExecOn(conn,
                        "IF OBJECT_ID('tempdb.." + tempName + "') IS NOT NULL DROP TABLE " + tempName, 60);
                }
                catch { }
                dt.Dispose();
            }
            return n;
        }

        string BuildInsertNotExistsSql(string tempName)
        {
            string keyJoin = string.Join(" AND ",
                BUSINESS_KEY.Select(k => "tgt.[" + k + "] = src.[" + k + "]").ToArray());
            string keyNotNull = string.Join(" AND ",
                BUSINESS_KEY.Select(k => "src.[" + k + "] IS NOT NULL").ToArray());
            string partition = string.Join(", ",
                BUSINESS_KEY.Select(k => "[" + k + "]").ToArray());

            string[] allCols = GetAllColumns();
            string colList = string.Join(", ", allCols.Select(c => "[" + c + "]").ToArray());

            return
                "SET XACT_ABORT ON;\n" +
                "INSERT INTO dbo.[" + STG_TABLE + "] (" + colList + ")\n" +
                "SELECT " + colList + "\n" +
                "FROM (\n" +
                "    SELECT " + colList + ",\n" +
                "           ROW_NUMBER() OVER (PARTITION BY " + partition +
                "                               ORDER BY [CreatedAt] DESC) AS __rn\n" +
                "    FROM " + tempName + "\n" +
                ") src\n" +
                "WHERE src.__rn = 1\n" +
                "  AND " + keyNotNull + "\n" +
                "  AND NOT EXISTS (\n" +
                "      SELECT 1 FROM dbo.[" + STG_TABLE + "] tgt WITH (UPDLOCK, HOLDLOCK)\n" +
                "      WHERE " + keyJoin + "\n" +
                "  );";
        }

        // ============================================================================
        // Déduplication finale
        // ============================================================================
        int DeduplicateStagingTable()
        {
            string partitionBy = string.Join(", ",
                BUSINESS_KEY.Select(k => "[" + k + "]").ToArray());
            string notNull = string.Join(" AND ",
                BUSINESS_KEY.Select(k => "[" + k + "] IS NOT NULL").ToArray());

            string sql =
                "SET XACT_ABORT ON;\n" +
                ";WITH dups AS (\n" +
                "    SELECT *,\n" +
                "           ROW_NUMBER() OVER (PARTITION BY " + partitionBy +
                "                               ORDER BY [CreatedAt] DESC, [InstanceId] DESC) AS __rn\n" +
                "    FROM dbo.[" + STG_TABLE + "]\n" +
                "    WHERE " + notNull + "\n" +
                ")\n" +
                "DELETE FROM dups WHERE __rn > 1;\n" +
                "SELECT COUNT_BIG(*) FROM dbo.[" + STG_TABLE + "];";

            using (var conn = OpenSql())
            using (var cmd = new SqlCommand(sql, conn) { CommandTimeout = 600 })
            {
                var res = cmd.ExecuteScalar();
                return res == null ? 0 : Convert.ToInt32(res);
            }
        }

        // ============================================================================
        // Verrou STG / ODS
        // ============================================================================
        bool StagingIsAbsorbed(string tableName)
        {
            using (var conn = OpenSql())
            using (var cmd = new SqlCommand(
                "SELECT ISNULL(absorbed, 1) FROM dbo.etl_stg_state WHERE table_name = @t", conn))
            {
                cmd.Parameters.Add("@t", SqlDbType.VarChar, 100).Value = tableName;
                var v = cmd.ExecuteScalar();
                if (v == null) return true;
                return Convert.ToBoolean(v);
            }
        }

        void MarkStagingLoaded(string tableName, int recordsCount)
        {
            string sql =
                "MERGE dbo.etl_stg_state WITH (HOLDLOCK) AS t\n" +
                "USING (SELECT @t AS table_name) AS s ON t.table_name = s.table_name\n" +
                "WHEN MATCHED THEN UPDATE SET\n" +
                "    last_run_id = @r, last_loaded_at = SYSUTCDATETIME(),\n" +
                "    records_count = @n, absorbed = 0, absorbed_at = NULL, absorbed_by = NULL\n" +
                "WHEN NOT MATCHED THEN INSERT (table_name, last_run_id, last_loaded_at, records_count, absorbed)\n" +
                "    VALUES (@t, @r, SYSUTCDATETIME(), @n, 0);";

            using (var conn = OpenSql())
            using (var cmd = new SqlCommand(sql, conn))
            {
                cmd.Parameters.Add("@t", SqlDbType.VarChar, 100).Value = tableName;
                cmd.Parameters.Add("@r", SqlDbType.VarChar, 50).Value = _runId;
                cmd.Parameters.Add("@n", SqlDbType.BigInt).Value = recordsCount;
                cmd.ExecuteNonQuery();
            }
        }

        void EnsureInfraTables()
        {
            string ddl =
                "IF OBJECT_ID('dbo.etl_stg_state') IS NULL\n" +
                "BEGIN\n" +
                "    CREATE TABLE dbo.etl_stg_state (\n" +
                "        table_name      VARCHAR(100)  NOT NULL PRIMARY KEY,\n" +
                "        last_run_id     VARCHAR(50)   NULL,\n" +
                "        last_loaded_at  DATETIME2(3)  NULL,\n" +
                "        records_count   BIGINT        NULL,\n" +
                "        absorbed        BIT           NOT NULL CONSTRAINT DF_stgs_abs DEFAULT 1,\n" +
                "        absorbed_at     DATETIME2(3)  NULL,\n" +
                "        absorbed_by     VARCHAR(100)  NULL\n" +
                "    );\n" +
                "    INSERT INTO dbo.etl_stg_state (table_name, absorbed) VALUES\n" +
                "        ('asten_supplier_orders', 1),\n" +
                "        ('asten_supplier_order_lines', 1),\n" +
                "        ('asten_delivery_lines', 1),\n" +
                "        ('asten_stock_article', 1);\n" +
                "END;";
            ExecSql(ddl);
        }

        // ============================================================================
        // SQL HELPERS
        // ============================================================================
        SqlConnection OpenSql()
        {
            var conn = new SqlConnection(CONN_STR);
            conn.Open();
            return conn;
        }

        void ExecSql(string sql)
        {
            using (var conn = OpenSql())
            using (var cmd = new SqlCommand(sql, conn) { CommandTimeout = 600 })
                cmd.ExecuteNonQuery();
        }

        void ExecOn(SqlConnection conn, string sql, int timeoutSec)
        {
            using (var cmd = new SqlCommand(sql, conn) { CommandTimeout = timeoutSec })
                cmd.ExecuteNonQuery();
        }

        // ============================================================================
        // LOGGING SSIS
        // ============================================================================
        void FireInfo(string msg) { bool f = false; Dts.Events.FireInformation(0, "AstenPull", msg, "", 0, ref f); }
        void FireWarning(string msg) { Dts.Events.FireWarning(0, "AstenPull", msg, "", 0); }
        void FireError(string msg) { Dts.Events.FireError(0, "AstenPull", msg, "", 0); }

        // ============================================================================
        // SUMMARY
        // ============================================================================
        void DisplaySummary(int finalCount, TimeSpan elapsed)
        {
            FireInfo("========== RÉCAPITULATIF MERGE 2 APIs ==========");
            foreach (var s in _stats.OrderBy(x => x.Instance))
            {
                string flag =
                    s.Failed ? " *FAIL*" :
                    s.Skipped ? " *SKIP*" :
                    string.Empty;
                FireInfo(string.Format(
                    "  pos{0,-3} {1,8:N0} cmds | enrichies={2,8:N0} | sans_code={3,6:N0} | {4,7:F1} min{5}",
                    s.Instance, s.Records, s.Enriched, s.NotEnriched,
                    s.DurationSec / 60.0, flag));
            }
            double pctEnriched = _totalRecords > 0
                ? (double)_totalEnriched * 100.0 / _totalRecords : 0;
            FireInfo(string.Format("PULL TOTAL          : {0:N0}", _totalRecords));
            FireInfo(string.Format("ENRICHIES (rich)    : {0:N0} ({1:F1}%)", _totalEnriched, pctEnriched));
            FireInfo(string.Format("SANS SupplierCode   : {0:N0}", _totalNotEnriched));
            FireInfo(string.Format("STG après dédup     : {0:N0}", finalCount));
            FireInfo(string.Format("Durée globale       : {0:F1} min", elapsed.TotalMinutes));
            FireInfo("================================================");
        }

        // ============================================================================
        // TEMPLATE DataTable
        // ============================================================================
        static DataTable CreateTemplate()
        {
            var dt = new DataTable();
            AddCol(dt, "InstanceId", typeof(int));
            AddCol(dt, "CreatedAt", typeof(DateTime));
            AddCol(dt, "Reference", typeof(string));
            AddCol(dt, "ShopReference", typeof(string));
            AddCol(dt, "OrderDate", typeof(DateTime));
            AddCol(dt, "ValidationDate", typeof(DateTime));
            AddCol(dt, "DeliveryDate", typeof(DateTime));
            AddCol(dt, "SupplierName", typeof(string));
            AddCol(dt, "SupplierCode", typeof(string));
            return dt;
        }

        static void AddCol(DataTable dt, string name, Type t)
        {
            var c = dt.Columns.Add(name, t);
            c.AllowDBNull = true;
        }

        static string[] GetAllColumns()
        {
            using (var dt = CreateTemplate())
            {
                var cols = new string[dt.Columns.Count];
                for (int i = 0; i < dt.Columns.Count; i++) cols[i] = dt.Columns[i].ColumnName;
                return cols;
            }
        }

        // ============================================================================
        // FILL — merge LEFT JOIN d'une commande /export/ avec son enrichissement /api/
        // ============================================================================
        static void FillTable(DataTable dt, List<MergedRow> recs, int inst, DateTime now)
        {
            foreach (var m in recs)
            {
                var exp = m.Export;     // jamais null
                var rich = m.Rich;       // peut être null (LEFT JOIN)

                try
                {
                    var row = dt.NewRow();
                    row["InstanceId"] = inst;
                    row["CreatedAt"] = now;

                    // Données venant de /export/ (source de vérité)
                    row["Reference"] = J.Str(exp, "reference", 100);
                    row["ShopReference"] = J.Str(exp, "shop__reference", 100);
                    row["OrderDate"] = J.Dt(exp, "date");
                    row["ValidationDate"] = J.Dt(exp, "validation_date");
                    row["DeliveryDate"] = J.Dt(exp, "delivery_date");
                    row["SupplierName"] = J.Str(exp, "supplier__name", 255);

                    // Enrichissement venant de /api/supplier_order/ (peut être NULL si pas trouvé)
                    if (rich != null)
                        row["SupplierCode"] = J.Nested(rich, "supplier", "code", 50);
                    else
                        row["SupplierCode"] = DBNull.Value;

                    dt.Rows.Add(row);
                }
                catch
                {
                    // ligne ignorée silencieusement (parsing error)
                }
            }
        }

        // ============================================================================
        // ACCÈS JSON SÛR
        // ============================================================================
        static class J
        {
            static readonly DateTime SQL_MIN = new DateTime(1753, 1, 1);

            // Version brute (string) sans DBNull, utile pour les clés de jointure
            public static string RawStr(Dictionary<string, object> r, string k)
            {
                if (r == null || !r.ContainsKey(k) || r[k] == null) return null;
                var s = r[k].ToString();
                return string.IsNullOrEmpty(s) ? null : s;
            }

            public static object Str(Dictionary<string, object> r, string k, int max)
            {
                if (r == null || !r.ContainsKey(k) || r[k] == null) return DBNull.Value;
                var s = r[k].ToString();
                if (s.Length == 0) return DBNull.Value;
                return s.Length > max ? (object)SafeTruncate(s, max) : (object)s;
            }

            public static object Dt(Dictionary<string, object> r, string k)
            {
                if (r == null || !r.ContainsKey(k) || r[k] == null) return DBNull.Value;
                var s = r[k].ToString();
                if (s.Length == 0) return DBNull.Value;
                DateTime v;
                if (DateTime.TryParse(s, CultureInfo.InvariantCulture,
                        DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out v))
                {
                    return v >= SQL_MIN ? (object)v : DBNull.Value;
                }
                return DBNull.Value;
            }

            public static object Nested(Dictionary<string, object> r, string parent, string child, int max)
            {
                if (r == null || !r.ContainsKey(parent) || r[parent] == null) return DBNull.Value;
                var nested = r[parent] as Dictionary<string, object>;
                if (nested == null || !nested.ContainsKey(child) || nested[child] == null) return DBNull.Value;
                var s = nested[child].ToString();
                if (s.Length == 0) return DBNull.Value;
                return s.Length > max ? (object)SafeTruncate(s, max) : (object)s;
            }

            static string SafeTruncate(string s, int max)
            {
                if (s == null || s.Length <= max) return s;
                if (char.IsHighSurrogate(s, max - 1)) max -= 1;
                return s.Substring(0, max);
            }
        }

        // ============================================================================
        // CLASSES INTERNES
        // ============================================================================
        sealed class MergedRow
        {
            public Dictionary<string, object> Export;   // /api/supplier_order/export/  (source vérité)
            public Dictionary<string, object> Rich;     // /api/supplier_order/         (peut être null)
        }

        sealed class PageResult
        {
            public List<Dictionary<string, object>> Records;
            public int FinalPage;
            public long Count;
        }

        sealed class InstanceStat
        {
            public int Instance;
            public int Records;
            public int Enriched;
            public int NotEnriched;
            public double DurationSec;
            public bool Failed;
            public bool Skipped;
        }

        enum ScriptResults
        {
            Success = Microsoft.SqlServer.Dts.Runtime.DTSExecResult.Success,
            Failure = Microsoft.SqlServer.Dts.Runtime.DTSExecResult.Failure
        }
    }
}