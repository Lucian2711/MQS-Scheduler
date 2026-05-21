using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;

namespace MQS_Scheduler
{
    enum QueueLevel
    {
        System      = 0, // prioritate maxima
        Interactive = 1, // prioritate medie
        Batch       = 2  // prioritate minima
    }

    enum WorkerState { Ready, Running, Finished }

    enum TaskType { Prime, Matrix, Hash, Sort, Pi }

    class Worker
    {
        public int Id;
        public QueueLevel Level;
        public TaskType Task;
        public volatile WorkerState State = WorkerState.Ready;

        public double BurstMs;
        public double RemainingMs;
        public double CpuUsedMs;
        public double GrantedMs;
        public SemaphoreSlim Gate    = new SemaphoreSlim(0, 1);
        public SemaphoreSlim Yielded = new SemaphoreSlim(0, 1);

        public Thread Thread;

        public double ArrivalMs;
        public double StartMs = -1;
        public double FinishMs = -1;

        public double Progress => BurstMs <= 0 ? 100 : (1 - RemainingMs / BurstMs) * 100.0;
    }

    class Program
    {
   
        const int    TOTAL_WORKERS      = 8;
        const int    SPAWN_INTERVAL_MS  = 1200;
        const double QUANTUM_SYSTEM     = 200;
        const double QUANTUM_INTERACTIVE= 400;
        const double QUANTUM_BATCH      = 600;
        const double BURST_MIN_MS       = 5000;
        const double BURST_MAX_MS       = 12000;
     
        static readonly List<Worker> SystemQ      = new List<Worker>();
        static readonly List<Worker> InteractiveQ = new List<Worker>();
        static readonly List<Worker> BatchQ       = new List<Worker>();
        static readonly object QLock = new object();

        static readonly List<Worker> AllWorkers = new List<Worker>();
        static readonly Stopwatch Clock = new Stopwatch();
        static readonly Random Rnd = new Random(12345);
        static readonly object ConsoleLock = new object();

        static volatile bool Running = true;
        static volatile bool SpawnerDone = false;

        static long primeSink, sortSink, hashSink;
        static double matrixSink, piSink;

        static void Main()
        {
            try { Console.OutputEncoding = Encoding.UTF8; } catch { }
            Banner();
            Clock.Start();

            //Procesul lanseaza thread-ul kernel process scheduler
            Thread kernel = new Thread(KernelLoop) { Name = "KERNEL" };
            kernel.Start();

            //Procesul creeaza in paralel thread-uri worker
            Thread spawner = new Thread(SpawnerLoop) { Name = "SPAWNER" };
            spawner.Start();

            spawner.Join();
            kernel.Join();

            ShutdownWorkers();
            PrintReport();

            Log(ConsoleColor.White, "\n>> Simulare incheiata.");
            if (!Console.IsInputRedirected)
            {
                Log(ConsoleColor.White, ">> Apasa o tasta pentru a iesi...");
                Console.ReadKey();
            }
        }

        static void SpawnerLoop()
        {
            for (int i = 0; i < TOTAL_WORKERS; i++)
            {
                CreateWorker(i + 1);
                Thread.Sleep(SPAWN_INTERVAL_MS);
            }
            SpawnerDone = true;
        }

        static void CreateWorker(int id)
        {
            QueueLevel level = PickLevel();
            var w = new Worker
            {
                Id        = id,
                Level     = level,
                Task      = (TaskType)Rnd.Next(0, 5),
                BurstMs   = BURST_MIN_MS + Rnd.NextDouble() * (BURST_MAX_MS - BURST_MIN_MS),
                ArrivalMs = Clock.Elapsed.TotalMilliseconds
            };
            w.RemainingMs = w.BurstMs;
            w.Thread = new Thread(() => WorkerLoop(w)) { Name = $"W{id}", IsBackground = true };
            w.Thread.Start();

            lock (QLock)
            {
                AllWorkers.Add(w);
                QueueOf(level).Add(w);
            }

            Log(LevelColor(level),
                $"[t={Sec(w.ArrivalMs)}] PROCES  -> creat Worker #{id,-2} | coada {level,-11} | task {w.Task,-6} | burst {w.BurstMs / 1000.0:0.0}s");
        }

        static QueueLevel PickLevel()
        {
            int r = Rnd.Next(0, 100);
            if (r < 25) return QueueLevel.System;
            if (r < 65) return QueueLevel.Interactive;
            return QueueLevel.Batch;
        }

        static void WorkerLoop(Worker w)
        {
            long primeCursor = 2;
            var localRnd = new Random(w.Id * 100 + 7);
            var sha = SHA256.Create();
            byte[] buf = new byte[64];
            localRnd.NextBytes(buf);

            while (true)
            {
                w.Gate.Wait();      
                if (!Running) break;

                double quantum = Math.Min(w.GrantedMs, w.RemainingMs);
                var sw = Stopwatch.StartNew();

                while (sw.Elapsed.TotalMilliseconds < quantum)
                    DoChunk(w.Task, ref primeCursor, sha, buf, localRnd);

                double used = sw.Elapsed.TotalMilliseconds;
                w.CpuUsedMs   += used;
                w.RemainingMs -= used;

                if (w.RemainingMs <= 0)
                {
                    w.RemainingMs = 0;
                    w.State = WorkerState.Finished;
                }

                w.Yielded.Release();
            }
            sha.Dispose();
        }

        static void DoChunk(TaskType t, ref long primeCursor, SHA256 sha, byte[] buf, Random r)
        {
            switch (t)
            {
                case TaskType.Prime:
                    for (int k = 0; k < 200; k++)
                    {
                        primeCursor++;
                        if (IsPrime(primeCursor)) primeSink++;
                    }
                    break;

                case TaskType.Matrix:
                    MultiplySmallMatrices();
                    break;

                case TaskType.Hash:
                    var h = buf;
                    for (int k = 0; k < 50; k++)
                        h = sha.ComputeHash(h);
                    hashSink += h[0];
                    break;

                case TaskType.Sort:
                    SortRandomArray(r);
                    break;

                case TaskType.Pi:
                    LeibnizChunk();
                    break;
            }
        }

        static bool IsPrime(long n)
        {
            if (n < 2) return false;
            for (long i = 2; i * i <= n; i++)
                if (n % i == 0) return false;
            return true;
        }

        static readonly double[,] MA = NewMatrix(24);
        static readonly double[,] MB = NewMatrix(24);
        static double[,] NewMatrix(int n)
        {
            var m = new double[n, n];
            var r = new Random(7);
            for (int i = 0; i < n; i++)
                for (int j = 0; j < n; j++)
                    m[i, j] = r.NextDouble();
            return m;
        }
        static void MultiplySmallMatrices()
        {
            int n = 24;
            double s = 0;
            for (int i = 0; i < n; i++)
                for (int j = 0; j < n; j++)
                {
                    double sum = 0;
                    for (int k = 0; k < n; k++)
                        sum += MA[i, k] * MB[k, j];
                    s += sum;
                }
            matrixSink += s;
        }

        static void SortRandomArray(Random r)
        {
            int[] a = new int[300];
            for (int i = 0; i < a.Length; i++) a[i] = r.Next();
            Array.Sort(a);
            sortSink += a[0];
        }

        static void LeibnizChunk()
        {
            double s = 0;
            for (int k = 0; k < 200000; k++)
                s += ((k % 2 == 0) ? 1.0 : -1.0) / (2 * k + 1);
            piSink += s;
        }

        
        static void KernelLoop()
        {
            Log(ConsoleColor.White,
                $"[t={Sec(0)}] KERNEL pornit. Asteptare procese\n");
            Worker prev = null;

            while (true)
            {
                Worker w = PickNext();

                if (w == null)
                {
                    if (SpawnerDone && AllFinished()) break;
                    Thread.Sleep(15);
                    continue;
                }

                if (prev != null && prev != w && prev.State != WorkerState.Finished
                    && (int)w.Level < (int)prev.Level)
                {
                    Log(ConsoleColor.DarkYellow,
                        $"[t={Sec(NowMs)}]   ! PREEMPTIE: Worker #{prev.Id} ({prev.Level}) intrerupt de Worker #{w.Id} ({w.Level})");
                }

                RunQuantum(w);
                prev = (w.State == WorkerState.Finished) ? null : w;
            }

            Log(ConsoleColor.White,
                $"\n[t={Sec(NowMs)}] Kernel toate procesele finalizate. Opresc scheduler-ul.");
        }

        static Worker PickNext()
        {
            lock (QLock)
            {
                if (SystemQ.Count > 0)      return SystemQ[0];
                if (InteractiveQ.Count > 0) return InteractiveQ[0];
                if (BatchQ.Count > 0)       return BatchQ[0];
                return null;
            }
        }

        static void RunQuantum(Worker w)
        {
            if (w.StartMs < 0) w.StartMs = NowMs;
            w.State = WorkerState.Running;
            w.GrantedMs = QuantumFor(w.Level);

            double before = w.RemainingMs;

            w.Gate.Release();
            w.Yielded.Wait();

            double ran = before - w.RemainingMs;

            Log(LevelColor(w.Level),
                $"[t={Sec(NowMs)}] RUN  W#{w.Id,-2} {Tag(w.Level)} {w.Task,-6} | felie {ran,5:0}ms | progres {w.Progress,5:0.0}% {QueuesSnapshot()}");

            lock (QLock)
            {
                var q = QueueOf(w.Level);
                if (w.State == WorkerState.Finished)
                {
                    q.Remove(w);
                    w.FinishMs = NowMs;
                    Log(LevelColor(w.Level),
                        $"[t={Sec(NowMs)}] DONE W#{w.Id,-2} {Tag(w.Level)} {w.Task,-6} | turnaround {(w.FinishMs - w.ArrivalMs) / 1000.0:0.0}s");
                }
                else
                {
                    w.State = WorkerState.Ready;
                    if (w.Level != QueueLevel.Batch && q.Count > 0 && q[0] == w)
                    {
                        q.RemoveAt(0);
                        q.Add(w);
                    }
                }
            }
        }

        static void ShutdownWorkers()
        {
            Running = false;
            lock (QLock)
            {
                foreach (var w in AllWorkers)
                    try { w.Gate.Release(); } catch { }
            }
            foreach (var w in AllWorkers)
                w.Thread.Join(500);
        }

        static void PrintReport()
        {
            lock (ConsoleLock)
            {
                Console.ForegroundColor = ConsoleColor.White;
                Console.WriteLine("\n==================== RAPORT FINAL (metrici scheduling) ====================");
                Console.WriteLine($"{"ID",-4}{"Coada",-12}{"Task",-7}{"Burst(s)",-10}{"Sosire(s)",-11}{"Start(s)",-10}{"Final(s)",-10}{"Turnaround",-12}{"Asteptare",-10}");
                Console.WriteLine(new string('-', 90));

                foreach (var w in AllWorkers.OrderBy(x => x.Id))
                {
                    double turn = (w.FinishMs - w.ArrivalMs) / 1000.0;
                    double wait = turn - w.CpuUsedMs / 1000.0;
                    Console.ForegroundColor = LevelColor(w.Level);
                    Console.WriteLine(
                        $"{w.Id,-4}{w.Level,-12}{w.Task,-7}{w.BurstMs / 1000.0,-10:0.00}{w.ArrivalMs / 1000.0,-11:0.00}{w.StartMs / 1000.0,-10:0.00}{w.FinishMs / 1000.0,-10:0.00}{turn,-12:0.00}{wait,-10:0.00}");
                }

                Console.ForegroundColor = ConsoleColor.White;
                Console.WriteLine(new string('-', 90));

                foreach (QueueLevel lvl in Enum.GetValues(typeof(QueueLevel)))
                {
                    var grp = AllWorkers.Where(x => x.Level == lvl).ToList();
                    if (grp.Count == 0) continue;
                    double avgTurn = grp.Average(x => (x.FinishMs - x.ArrivalMs) / 1000.0);
                    double avgWait = grp.Average(x => (x.FinishMs - x.ArrivalMs) / 1000.0 - x.CpuUsedMs / 1000.0);
                    Console.ForegroundColor = LevelColor(lvl);
                    Console.WriteLine($"  Media {lvl,-11}: turnaround={avgTurn:0.00}s | asteptare={avgWait:0.00}s   ({grp.Count} procese)");
                }

                _ = primeSink + sortSink + hashSink + (long)(matrixSink + piSink); // marcheaza "sink"-urile ca folosite

                Console.ForegroundColor = ConsoleColor.White;
                Console.WriteLine("===========================================================================");
                Console.WriteLine("  Observatie: cozile de prioritate mare (System) au asteptare mica,");
                Console.WriteLine("  iar Batch-ul (prioritate minima, FCFS) asteapta cel mai mult -> comportament MQS.");
                Console.ResetColor();
            }
        }

        
        static double NowMs => Clock.Elapsed.TotalMilliseconds;
        static string Sec(double ms) => (ms / 1000.0).ToString("0.0") + "s";

        static List<Worker> QueueOf(QueueLevel l) =>
            l == QueueLevel.System ? SystemQ : l == QueueLevel.Interactive ? InteractiveQ : BatchQ;

        static double QuantumFor(QueueLevel l) =>
            l == QueueLevel.System ? QUANTUM_SYSTEM : l == QueueLevel.Interactive ? QUANTUM_INTERACTIVE : QUANTUM_BATCH;

        static bool AllFinished()
        {
            lock (QLock) return SystemQ.Count == 0 && InteractiveQ.Count == 0 && BatchQ.Count == 0;
        }

        static string QueuesSnapshot()
        {
            lock (QLock) return $"[cozi S:{SystemQ.Count} I:{InteractiveQ.Count} B:{BatchQ.Count}]";
        }

        static string Tag(QueueLevel l) =>
            l == QueueLevel.System ? "[SYS]" : l == QueueLevel.Interactive ? "[INT]" : "[BAT]";

        static ConsoleColor LevelColor(QueueLevel l) =>
            l == QueueLevel.System ? ConsoleColor.Red :
            l == QueueLevel.Interactive ? ConsoleColor.Cyan : ConsoleColor.Green;

        static void Log(ConsoleColor c, string msg)
        {
            lock (ConsoleLock)
            {
                var old = Console.ForegroundColor;
                Console.ForegroundColor = c;
                Console.WriteLine(msg);
                Console.ForegroundColor = old;
            }
        }

        static void Banner()
        {
            string b =
                "============================================================\n" +
                "  SIMULARE MQS - Multilevel Queue Scheduling (kernel SO C#)\n" +
                "  Implementare cu thread-uri in C# (.NET)\n" +
                "============================================================\n" +
                "  Cozi (fiecare proces e alocat PERMANENT unei cozi):\n" +
                $"    [SYS] System      - prioritate MAXIMA - Round Robin (q={QUANTUM_SYSTEM}ms)\n" +
                $"    [INT] Interactive - prioritate MEDIE  - Round Robin (q={QUANTUM_INTERACTIVE}ms)\n" +
                "    [BAT] Batch       - prioritate MINIMA - FCFS\n" +
                "  Intre cozi: prioritate fixa cu PREEMPTIE  (SYS > INT > BAT)\n" +
                "============================================================";
            Log(ConsoleColor.White, b);
        }
    }
}
