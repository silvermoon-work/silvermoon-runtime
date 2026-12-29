using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.ComponentModel;
using System.Globalization;
using System.IO;
using System.IO.Pipes;
using System.Runtime.InteropServices;
using System.Security.AccessControl;
using System.Security.Principal;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;

internal static class WindowsHost
{
    private const int Chunk = 32768;
    private static readonly Stream Input = Console.OpenStandardInput();
    private static readonly Stream Output = Console.OpenStandardOutput();
    private static readonly object OutputLock = new object();
    private static readonly ConcurrentDictionary<int, Connection> Connections =
        new ConcurrentDictionary<int, Connection>();
    private static int nextConnection;

    [StructLayout(LayoutKind.Sequential)]
    private struct SecurityAttributes
    {
        public int Length;
        public IntPtr Descriptor;
        public int Inherit;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafePipeHandle CreateNamedPipe(
        string name, uint openMode, uint pipeMode, uint maxInstances,
        uint outSize, uint inSize, uint timeout, ref SecurityAttributes security);

    private static NamedPipeServerStream NewPipe(string name, bool first)
    {
        var user = WindowsIdentity.GetCurrent().User;
        var security = new PipeSecurity();
        security.SetOwner(user);
        security.SetAccessRuleProtection(true, false);
        security.AddAccessRule(new PipeAccessRule(user, PipeAccessRights.FullControl, AccessControlType.Allow));
        var buffer = GCHandle.Alloc(security.GetSecurityDescriptorBinaryForm(), GCHandleType.Pinned);
        try
        {
            var attrs = new SecurityAttributes {
                Length = Marshal.SizeOf(typeof(SecurityAttributes)),
                Descriptor = buffer.AddrOfPinnedObject()
            };
            const uint overlapped = 0x40000000;
            const uint firstInstance = 0x00080000;
            const uint rejectRemoteClients = 8;
            var handle = CreateNamedPipe(name, overlapped | (first ? firstInstance : 0) | 3,
                rejectRemoteClients, 255, Chunk, Chunk, 0, ref attrs);
            if (handle.IsInvalid) throw new Win32Exception();
            return new NamedPipeServerStream(PipeDirection.InOut, true, false, handle);
        }
        finally { buffer.Free(); }
    }

    private static void Frame(byte type, int id, byte[] payload, int count)
    {
        lock (OutputLock)
        {
            Output.WriteByte(type);
            var header = new byte[8];
            Buffer.BlockCopy(BitConverter.GetBytes(id), 0, header, 0, 4);
            Buffer.BlockCopy(BitConverter.GetBytes(count), 0, header, 4, 4);
            Output.Write(header, 0, header.Length);
            if (count != 0) Output.Write(payload, 0, count);
            Output.Flush();
        }
    }

    private static bool Fill(byte[] buffer)
    {
        for (var offset = 0; offset < buffer.Length;)
        {
            var length = Input.Read(buffer, offset, buffer.Length - offset);
            if (length == 0) return false;
            offset += length;
        }
        return true;
    }

    private sealed class Connection
    {
        private readonly int id;
        private readonly NamedPipeServerStream pipe;
        private readonly SemaphoreSlim credit = new SemaphoreSlim(0, 1);
        private readonly CancellationTokenSource cancelled = new CancellationTokenSource();
        private int writing;

        public Connection(int id, NamedPipeServerStream pipe)
        {
            this.id = id;
            this.pipe = pipe;
        }

        public async Task ReadLoop()
        {
            try
            {
                var buffer = new byte[Chunk];
                Frame(1, id, null, 0);
                while (true)
                {
                    await credit.WaitAsync(cancelled.Token);
                    var length = await pipe.ReadAsync(buffer, 0, buffer.Length);
                    if (length == 0) break;
                    Frame(2, id, buffer, length);
                }
            }
            catch (IOException) {}
            catch (ObjectDisposedException) {}
            catch (OperationCanceledException) {}
            finally { Close(); }
        }

        public void Allow() { if (!cancelled.IsCancellationRequested) credit.Release(); }

        public async Task Write(byte[] data)
        {
            if (Interlocked.Exchange(ref writing, 1) != 0) { Close(); return; }
            try
            {
                await pipe.WriteAsync(data, 0, data.Length);
                Interlocked.Exchange(ref writing, 0);
                Frame(4, id, null, 0);
            }
            catch (IOException) { Close(); }
            catch (ObjectDisposedException) { Close(); }
        }

        public void Close()
        {
            Connection ignored;
            if (!Connections.TryRemove(id, out ignored)) return;
            cancelled.Cancel();
            pipe.Dispose();
            Frame(3, id, null, 0);
        }
    }

    private static async Task Accept(string name)
    {
        var pipe = NewPipe(name, true);
        Frame(0, 0, null, 0);
        while (true)
        {
            await Task.Factory.FromAsync(pipe.BeginWaitForConnection, pipe.EndWaitForConnection, null);
            var id = Interlocked.Increment(ref nextConnection);
            var accepted = pipe;
            pipe = NewPipe(name, false);
            if (Connections.Count >= 240) { accepted.Dispose(); continue; }
            var connection = new Connection(id, accepted);
            if (!Connections.TryAdd(id, connection)) throw new IOException();
            Track(connection.ReadLoop());
        }
    }

    private static void Track(Task task)
    {
        task.ContinueWith(delegate { Environment.Exit(2); }, TaskContinuationOptions.OnlyOnFaulted);
    }

    private static void RunPipe(string name)
    {
        Track(Accept(name));
        var header = new byte[9];
        while (Fill(header))
        {
            var type = header[0];
            var id = BitConverter.ToInt32(header, 1);
            var length = BitConverter.ToInt32(header, 5);
            if (length < 0 || length > Chunk) throw new IOException();
            var data = new byte[length];
            if (!Fill(data)) return;
            Connection connection;
            if (!Connections.TryGetValue(id, out connection)) continue;
            if (type == 2 && length != 0) Track(connection.Write(data));
            else if (type == 3 && length == 0) connection.Close();
            else if (type == 4 && length == 0) connection.Allow();
            else throw new IOException();
        }
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct JobBasic
    {
        public long ProcessTime, JobTime;
        public uint Flags;
        public UIntPtr MinWorking, MaxWorking;
        public uint ActiveLimit;
        public UIntPtr Affinity;
        public uint Priority, Scheduling;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct JobLimits
    {
        public JobBasic Basic;
        public ulong ReadOps, WriteOps, OtherOps, ReadBytes, WriteBytes, OtherBytes;
        public UIntPtr ProcessMemory, JobMemory, PeakProcessMemory, PeakJobMemory;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct Accounting
    {
        public long User, Kernel, PeriodUser, PeriodKernel;
        public uint PageFaults, Created, Active, Terminated;
    }

    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
    private struct Startup
    {
        public uint Size;
        public IntPtr Reserved, Desktop, Title;
        public uint X, Y, Width, Height, CharsX, CharsY, Fill, Flags;
        public ushort Show, ReservedSize;
        public IntPtr ReservedBytes, Input, Output, Error;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct ProcessInfo
    {
        public IntPtr Process, Thread;
        public uint Pid, Tid;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct StartupEx
    {
        public Startup StartupInfo;
        public IntPtr Attributes;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateJobObject(IntPtr attributes, string name);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetInformationJobObject(SafeFileHandle job, int type, ref JobLimits limits, int length);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool QueryInformationJobObject(SafeFileHandle job, int type, out Accounting accounting, int length, IntPtr returned);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AssignProcessToJobObject(SafeFileHandle job, IntPtr process);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool TerminateJobObject(SafeFileHandle job, uint exitCode);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool TerminateProcess(IntPtr process, uint exitCode);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CloseHandle(IntPtr handle);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint ResumeThread(IntPtr thread);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint WaitForSingleObject(IntPtr handle, uint timeout);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint WaitForMultipleObjects(uint count, IntPtr[] handles, bool all, uint timeout);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern SafeFileHandle OpenProcess(uint access, bool inherit, uint pid);
    [DllImport("kernel32.dll")]
    private static extern IntPtr GetCurrentProcess();
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetExitCodeProcess(IntPtr process, out uint code);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode)]
    private static extern void GetStartupInfo(out Startup startup);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool CreateProcess(string app, StringBuilder command, IntPtr processAttrs,
        IntPtr threadAttrs, bool inherit, uint flags, IntPtr environment, string cwd,
        ref Startup startup, out ProcessInfo info);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true, EntryPoint = "CreateProcessW")]
    private static extern bool CreateProcessInJob(string app, StringBuilder command, IntPtr processAttrs,
        IntPtr threadAttrs, bool inherit, uint flags, IntPtr environment, string cwd,
        ref StartupEx startup, out ProcessInfo info);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool InitializeProcThreadAttributeList(IntPtr list, int count, int flags, ref IntPtr size);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool UpdateProcThreadAttribute(IntPtr list, uint flags, IntPtr attribute,
        IntPtr value, IntPtr size, IntPtr previousValue, IntPtr returnSize);
    [DllImport("kernel32.dll")]
    private static extern void DeleteProcThreadAttributeList(IntPtr list);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetProcessTimes(IntPtr process, out long creation, out long exit,
        out long kernel, out long user);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool MoveFileEx(string from, string to, uint flags);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CreatePipe(out SafeFileHandle read, out SafeFileHandle write,
        ref SecurityAttributes security, uint size);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetHandleInformation(SafeFileHandle handle, uint mask, uint flags);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint GetFileType(SafeFileHandle handle);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern SafeFileHandle GetStdHandle(int id);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFile(string name, uint access, uint share,
        ref SecurityAttributes security, uint disposition, uint flags, IntPtr template);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool WriteFile(SafeFileHandle handle, byte[] data, uint length,
        out uint written, IntPtr overlapped);

    private static string Quote(string arg)
    {
        var result = new StringBuilder("\"");
        var slashes = 0;
        foreach (var c in arg)
        {
            if (c == '\\') { slashes++; continue; }
            result.Append('\\', c == '"' ? slashes * 2 + 1 : slashes);
            slashes = 0;
            result.Append(c);
        }
        return result.Append('\\', slashes * 2).Append('"').ToString();
    }

    private static ProcessInfo CreateHeld(SafeFileHandle job, string app, StringBuilder cmd, Startup startup)
    {
        var size = IntPtr.Zero;
        InitializeProcThreadAttributeList(IntPtr.Zero, 2, 0, ref size);
        if (size == IntPtr.Zero) throw new Win32Exception();
        var attributes = Marshal.AllocHGlobal(size);
        var initialized = false;
        var handles = Marshal.AllocHGlobal(4 * IntPtr.Size);
        try
        {
            initialized = InitializeProcThreadAttributeList(attributes, 2, 0, ref size);
            Marshal.WriteIntPtr(handles, job.DangerousGetHandle());
            Marshal.WriteIntPtr(handles, IntPtr.Size, startup.Input);
            Marshal.WriteIntPtr(handles, 2 * IntPtr.Size, startup.Output);
            Marshal.WriteIntPtr(handles, 3 * IntPtr.Size, startup.Error);
            var handleCount = startup.Output == startup.Error ? 2 : 3;
            if (!initialized || !UpdateProcThreadAttribute(attributes, 0, new IntPtr(0x0002000D),
                handles, new IntPtr(IntPtr.Size), IntPtr.Zero, IntPtr.Zero) ||
                !UpdateProcThreadAttribute(attributes, 0, new IntPtr(0x00020002),
                IntPtr.Add(handles, IntPtr.Size), new IntPtr(handleCount * IntPtr.Size), IntPtr.Zero, IntPtr.Zero))
                throw new Win32Exception();
            startup.Size = (uint)Marshal.SizeOf(typeof(StartupEx));
            var extended = new StartupEx { StartupInfo = startup, Attributes = attributes };
            ProcessInfo proc;
            if (!CreateProcessInJob(app, cmd, IntPtr.Zero, IntPtr.Zero, true, 0x08080004,
                IntPtr.Zero, null, ref extended, out proc)) throw new Win32Exception();
            return proc;
        }
        finally
        {
            if (initialized) DeleteProcThreadAttributeList(attributes);
            Marshal.FreeHGlobal(handles);
            Marshal.FreeHGlobal(attributes);
        }
    }

    private static SafeFileHandle[] BusinessHandles()
    {
        Startup startup;
        GetStartupInfo(out startup);
        // Node/libuv writes its extra stdio handles in the Windows CRT descriptor table.
        const int count = 6;
        if (startup.ReservedBytes == IntPtr.Zero ||
            startup.ReservedSize < 4 + count * (1 + IntPtr.Size) ||
            Marshal.ReadInt32(startup.ReservedBytes) != count) throw new IOException();
        var result = new SafeFileHandle[3];
        var control = new[] { startup.Input, startup.Output, startup.Error };
        for (var i = 3; i < count; i++)
        {
            var handle = Marshal.ReadIntPtr(startup.ReservedBytes, 4 + count + i * IntPtr.Size);
            if (handle == IntPtr.Zero || handle == new IntPtr(-1) ||
                Array.IndexOf(control, handle) >= 0) throw new IOException();
            for (var previous = 0; previous < i - 3; previous++)
                if (result[previous].DangerousGetHandle() == handle) throw new IOException();
            result[i - 3] = new SafeFileHandle(handle, true);
            if (GetFileType(result[i - 3]) != 3 ||
                !SetHandleInformation(result[i - 3], 1, 1)) throw new IOException();
        }
        return result;
    }

    private static void RunJob(string[] args, bool held, bool proved = false, bool business = false)
    {
        var index = proved ? 3 : 1;
        var proofBase = proved ? Path.Combine(args[1], args[2]) : null;
        Guid evidenceId;
        if (proved && !Guid.TryParseExact(args[2], "D", out evidenceId))
            throw new IOException();
        using (var proof = proved ? new FileStream(proofBase + ".pending", FileMode.CreateNew,
            FileAccess.Write, FileShare.None) : null)
        using (var job = CreateJobObject(IntPtr.Zero, null))
        {
            var limits = new JobLimits { Basic = new JobBasic { Flags = 0x2000 } };
            if (job.IsInvalid || !SetInformationJobObject(job, 9, ref limits, Marshal.SizeOf(typeof(JobLimits))))
                throw new Win32Exception();
            var cmd = new StringBuilder(Quote(args[index]));
            for (var i = index + 1; i < args.Length; i++) cmd.Append(' ').Append(Quote(args[i]));
            if (business)
            {
                var pipes = BusinessHandles();
                ProcessInfo proc;
                try
                {
                    var startup = new Startup {
                        Flags = 0x100, Input = pipes[0].DangerousGetHandle(),
                        Output = pipes[1].DangerousGetHandle(), Error = pipes[2].DangerousGetHandle()
                    };
                    proc = CreateHeld(job, args[index], cmd, startup);
                }
                finally
                {
                    foreach (var pipe in pipes) pipe.Dispose();
                }
                Supervise(job, proc, null, true, proof, proofBase, proved ? args[2] : null, true);
                return;
            }
            var security = new SecurityAttributes {
                Length = Marshal.SizeOf(typeof(SecurityAttributes)), Inherit = 1
            };
            SafeFileHandle input, controlWriter;
            if (!CreatePipe(out input, out controlWriter, ref security, 0))
                throw new Win32Exception();
            using (controlWriter)
            using (input)
            using (var nil = CreateFile("NUL", 0x40000000, 3, ref security, 3, 0, IntPtr.Zero))
            {
                if (nil.IsInvalid || !SetHandleInformation(controlWriter, 1, 0))
                    throw new Win32Exception();
                foreach (var id in new[] { -10, -11, -12 })
                {
                    var inherited = GetStdHandle(id);
                    if (!inherited.IsInvalid && !SetHandleInformation(inherited, 1, 0))
                        throw new Win32Exception();
                    inherited.SetHandleAsInvalid();
                }
                var startup = new Startup {
                    Size = (uint)Marshal.SizeOf(typeof(Startup)), Flags = 0x100,
                    Input = input.DangerousGetHandle(), Output = nil.DangerousGetHandle(),
                    Error = nil.DangerousGetHandle()
                };
                ProcessInfo proc;
                if (held) proc = CreateHeld(job, args[index], cmd, startup);
                else if (!CreateProcess(args[index], cmd, IntPtr.Zero, IntPtr.Zero, true,
                    0x08000004, IntPtr.Zero, null, ref startup, out proc))
                    throw new Win32Exception();
                input.Dispose();
                Supervise(job, proc, controlWriter, held, proof, proofBase, proved ? args[2] : null);
            }
        }
    }

    private static bool MonitorLine(string line)
    {
        try
        {
            Console.WriteLine(line);
            Console.Out.Flush();
            return true;
        }
        catch (IOException) { return false; }
    }

    private static int ReadControl()
    {
        try { return Input.ReadByte(); }
        catch (IOException) { return -1; }
    }

    private static void Supervise(SafeFileHandle job, ProcessInfo proc, SafeFileHandle controlWriter,
        bool held, FileStream proof, string proofBase, string id, bool business = false)
    {
            var assigned = false;
            try
            {
                assigned = held || AssignProcessToJobObject(job, proc.Process);
                if (!assigned) throw new Win32Exception();
                var release = true;
                string identity = null;
                if (held)
                {
                    long creation, exit, kernel, user;
                    if (!GetProcessTimes(proc.Process, out creation, out exit, out kernel, out user))
                        throw new Win32Exception();
                    identity = proc.Pid.ToString(CultureInfo.InvariantCulture) + " " +
                        creation.ToString(CultureInfo.InvariantCulture);
                    release = MonitorLine("held " + identity) && ReadControl() == 'G';
                }
                var timer = Stopwatch.StartNew();
                if (release)
                {
                    if (ResumeThread(proc.Thread) == uint.MaxValue) throw new Win32Exception();
                    release = MonitorLine("ready");
                }
                if (release)
                {
                    var control = Task.Factory.StartNew<int>(ReadControl, TaskCreationOptions.LongRunning);
                    long cancel = -1;
                    while (true)
                    {
                        var state = WaitForSingleObject(proc.Process, 25);
                        if (state == 0 || (control.IsCompleted && control.Result == -1)) break;
                        if (state != 258) throw new Win32Exception();
                        if (control.IsCompleted && control.Result == 'C' && cancel < 0)
                        {
                            if (controlWriter != null)
                            {
                                uint written;
                                WriteFile(controlWriter, new byte[] { (byte)'C' }, 1, out written, IntPtr.Zero);
                            }
                            cancel = timer.ElapsedMilliseconds + 3000;
                        }
                        if (cancel >= 0 && timer.ElapsedMilliseconds >= cancel) break;
                    }
                }

                const uint stoppedExitCode = 0xE0534D01;
                bool leaderRunning = business && WaitForSingleObject(proc.Process, 0) == 258;
                if (!TerminateJobObject(job, business ? stoppedExitCode : 1)) throw new Win32Exception();
                var deadline = timer.ElapsedMilliseconds + 5000;
                while (true)
                {
                    Accounting accounting;
                    if (!QueryInformationJobObject(job, 1, out accounting,
                        Marshal.SizeOf(typeof(Accounting)), IntPtr.Zero)) throw new Win32Exception();
                    if (accounting.Active == 0) break;
                    if (timer.ElapsedMilliseconds >= deadline) throw new TimeoutException();
                    Thread.Sleep(20);
                }
                if (proof != null)
                {
                    var evidence = Encoding.ASCII.GetBytes("v1 " + id + " " + identity + "\n");
                    proof.Write(evidence, 0, evidence.Length);
                    proof.Flush(true);
                    proof.Dispose();
                    if (!MoveFileEx(proofBase + ".pending", proofBase + ".empty", 8))
                        throw new Win32Exception();
                }
                if (business && release)
                {
                    uint code;
                    if (!GetExitCodeProcess(proc.Process, out code)) throw new Win32Exception();
                    if (!MonitorLine((leaderRunning && code == stoppedExitCode ? "stopped " : "exit ") +
                        code.ToString(CultureInfo.InvariantCulture)) && proof == null)
                        throw new IOException();
                }
                if (!MonitorLine("empty") && proof == null) throw new IOException();
            }
            finally
            {
                if (!assigned)
                {
                    if (!TerminateProcess(proc.Process, 1) || WaitForSingleObject(proc.Process, 5000) != 0)
                        Environment.Exit(2);
                }
                CloseHandle(proc.Process);
                CloseHandle(proc.Thread);
        }
    }

    private static void CheckHome(string directory)
    {
        var root = Path.GetPathRoot(directory);
        var drive = new DriveInfo(root);
        if (drive.DriveType != DriveType.Fixed ||
            (drive.DriveFormat != "NTFS" && drive.DriveFormat != "ReFS"))
            throw new IOException();
        if ((File.GetAttributes(directory) & FileAttributes.ReparsePoint) != 0)
            throw new IOException();
        var user = WindowsIdentity.GetCurrent().User;
        var security = Directory.GetAccessControl(directory, AccessControlSections.Owner | AccessControlSections.Access);
        if (!user.Equals(security.GetOwner(typeof(SecurityIdentifier)))) throw new IOException();
        foreach (FileSystemAccessRule rule in security.GetAccessRules(true, true, typeof(SecurityIdentifier)))
        {
            var sid = (SecurityIdentifier)rule.IdentityReference;
            if (rule.AccessControlType == AccessControlType.Allow &&
                (rule.PropagationFlags & PropagationFlags.InheritOnly) == 0 &&
                !sid.Equals(user) && !sid.IsWellKnown(WellKnownSidType.LocalSystemSid) &&
                !sid.IsWellKnown(WellKnownSidType.BuiltinAdministratorsSid))
                throw new IOException();
        }
    }

    private static void EnsureLaunchDirectory(string directory)
    {
        if (!Directory.Exists(directory))
        {
            CheckHome(Path.GetDirectoryName(directory));
            var user = WindowsIdentity.GetCurrent().User;
            var security = new DirectorySecurity();
            security.SetOwner(user);
            security.SetAccessRuleProtection(true, false);
            security.AddAccessRule(new FileSystemAccessRule(user, FileSystemRights.FullControl,
                InheritanceFlags.ContainerInherit | InheritanceFlags.ObjectInherit,
                PropagationFlags.None, AccessControlType.Allow));
            Directory.CreateDirectory(directory, security);
        }
        CheckHome(directory);
    }

    private static long Created(IntPtr process)
    {
        long creation, exit, kernel, user;
        if (!GetProcessTimes(process, out creation, out exit, out kernel, out user))
            throw new Win32Exception();
        return creation;
    }

    private static int RunPublicationKernel(string[] args)
    {
        var binary = Environment.GetEnvironmentVariable("SM_PUBLICATION_KERNEL");
        uint ownerPid;
        if (String.IsNullOrEmpty(binary) || !Path.IsPathRooted(binary) ||
            !UInt32.TryParse(Environment.GetEnvironmentVariable("SM_PUBLICATION_OWNER"),
                NumberStyles.None, CultureInfo.InvariantCulture, out ownerPid) || ownerPid == 0)
            throw new IOException();
        using (var owner = OpenProcess(0x00101000, false, ownerPid))
        using (var job = CreateJobObject(IntPtr.Zero, null))
        {
            // Hold the original lifetime handle, never act on a recycled PID.
            if (owner.IsInvalid || Created(owner.DangerousGetHandle()) >= Created(GetCurrentProcess()) ||
                WaitForSingleObject(owner.DangerousGetHandle(), 0) != 258)
                throw new IOException();
            var limits = new JobLimits { Basic = new JobBasic { Flags = 0x2000 } };
            if (job.IsInvalid || !SetInformationJobObject(job, 9, ref limits, Marshal.SizeOf(typeof(JobLimits))))
                throw new Win32Exception();
            var command = new StringBuilder(Quote(binary));
            foreach (var arg in args) command.Append(' ').Append(Quote(arg));
            var security = new SecurityAttributes {
                Length = Marshal.SizeOf(typeof(SecurityAttributes)), Inherit = 1
            };
            using (var input = CreateFile("NUL", 0x80000000, 3, ref security, 3, 0, IntPtr.Zero))
            using (var output = CreateFile("NUL", 0x40000000, 3, ref security, 3, 0, IntPtr.Zero))
            using (var error = GetStdHandle(-12))
            {
                if (input.IsInvalid || output.IsInvalid || error.IsInvalid ||
                    !SetHandleInformation(error, 1, 1)) throw new Win32Exception();
                var proc = CreateHeld(job, binary, command, new Startup {
                    Flags = 0x100, Input = input.DangerousGetHandle(),
                    Output = output.DangerousGetHandle(), Error = error.DangerousGetHandle()
                });
                try
                {
                    if (WaitForSingleObject(owner.DangerousGetHandle(), 0) != 258) return 2;
                    if (ResumeThread(proc.Thread) == UInt32.MaxValue) throw new Win32Exception();
                    var state = WaitForMultipleObjects(2, new[] {
                        owner.DangerousGetHandle(), proc.Process
                    }, false, UInt32.MaxValue);
                    if (state == 0) return 2;
                    uint code;
                    if (state != 1 || !GetExitCodeProcess(proc.Process, out code))
                        throw new Win32Exception();
                    return unchecked((int)code);
                }
                finally
                {
                    CloseHandle(proc.Process);
                    CloseHandle(proc.Thread);
                }
            }
        }
    }

    private static int Main(string[] args)
    {
        try
        {
            if (args.Length == 2 && args[0] == "pipe") RunPipe(args[1]);
            else if (args.Length >= 2 && args[0] == "job") RunJob(args, false);
            else if (args.Length >= 2 && args[0] == "held-job") RunJob(args, true);
            else if (args.Length >= 4 && args[0] == "proved-job") RunJob(args, true, true);
            else if (args.Length >= 2 && args[0] == "held-business") RunJob(args, true, false, true);
            else if (args.Length >= 4 && args[0] == "proved-business") RunJob(args, true, true, true);
            else if (args.Length == 2 && args[0] == "home") CheckHome(args[1]);
            else if (args.Length == 2 && args[0] == "launch-directory") EnsureLaunchDirectory(args[1]);
            else if (args.Length >= 2 && args[0] == "--state-dir") return RunPublicationKernel(args);
            else return 2;
            return 0;
        }
        catch (Exception) { return 2; }
    }
}
