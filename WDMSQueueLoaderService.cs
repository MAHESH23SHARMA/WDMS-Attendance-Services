using System;
using System.Configuration;
using System.Data;
using System.Data.SqlClient;
using System.ServiceProcess;
using System.Threading;

namespace WDMSQueueLoaderService
{
    public class WDMSQueueLoaderService : ServiceBase
    {
        private Timer _timer;
        private int _isRunning;
        private int _intervalSeconds;
        private int _batchSize;
        private string _connectionString;

        public WDMSQueueLoaderService()
        {
            ServiceName = "WDMSQueueLoaderService";
            CanStop = true;
            CanPauseAndContinue = false;
            AutoLog = false;
        }

        protected override void OnStart(string[] args)
        {
            LoadConfig();
            SimpleLogger.Info("Starting WDMSQueueLoaderService. IntervalSeconds=" + _intervalSeconds + ", BatchSize=" + _batchSize);
            _timer = new Timer(DoWork, null, TimeSpan.Zero, TimeSpan.FromSeconds(_intervalSeconds));
        }

        protected override void OnStop()
        {
            SimpleLogger.Info("Stopping WDMSQueueLoaderService.");
            if (_timer != null) { _timer.Dispose(); _timer = null; }
        }

        public void RunAsConsole(string[] args)
        {
            OnStart(args);
            Console.WriteLine("WDMSQueueLoaderService running in console mode. Press ENTER to stop.");
            Console.ReadLine();
            OnStop();
        }

        private void LoadConfig()
        {
            _connectionString = ConfigurationManager.ConnectionStrings["SDMS"].ConnectionString;
            _intervalSeconds = GetIntSetting("ServiceIntervalSeconds", 2);
            _batchSize = GetIntSetting("BatchSize", 1000);
        }

        private int GetIntSetting(string key, int defaultValue)
        {
            int value;
            return int.TryParse(ConfigurationManager.AppSettings[key], out value) ? value : defaultValue;
        }

        private void DoWork(object state)
        {
            if (Interlocked.Exchange(ref _isRunning, 1) == 1) return;
            try
            {
                int inserted = LoadQueue();
                if (inserted > 0) SimpleLogger.Info("Queued " + inserted + " iclock_transaction records.");
            }
            catch (Exception ex)
            {
                SimpleLogger.Error("Loader failed.", ex);
            }
            finally
            {
                Interlocked.Exchange(ref _isRunning, 0);
            }
        }

        private int LoadQueue()
        {
            const string sql = @"
;WITH Pending AS
(
    SELECT TOP (@BatchSize) T.Id
    FROM dbo.iclock_transaction T WITH (READPAST)
    WHERE ISNULL(T.uploadFlag,0) = 0
      AND NOT EXISTS
      (
          SELECT 1
          FROM dbo.WDMS_AttendanceQueue Q
          WHERE Q.RecId = T.Id
      )
    ORDER BY T.Id
)
INSERT INTO dbo.WDMS_AttendanceQueue (RecId)
SELECT Id FROM Pending;";
            using (SqlConnection con = new SqlConnection(_connectionString))
            using (SqlCommand cmd = new SqlCommand(sql, con))
            {
                cmd.CommandType = CommandType.Text;
                cmd.CommandTimeout = 60;
                cmd.Parameters.Add("@BatchSize", SqlDbType.Int).Value = _batchSize;
                con.Open();
                return cmd.ExecuteNonQuery();
            }
        }
    }
}
