using System;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Win32.SafeHandles;

static class CheckerLauncher {
    [StructLayout(LayoutKind.Sequential)]
    struct StartupInfo {
        public int size;
        public IntPtr reserved, desktop, title;
        public int x, y, xSize, ySize, xChars, yChars, fill, flags;
        public short show, reservedSize;
        public IntPtr reservedBytes, input, output, error;
    }

    [StructLayout(LayoutKind.Sequential)]
    struct StartupInfoEx {
        public StartupInfo startup;
        public IntPtr attributes;
    }

    [StructLayout(LayoutKind.Sequential)]
    struct ProcessInfo {
        public IntPtr process, thread;
        public int pid, tid;
    }

    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool InitializeProcThreadAttributeList(IntPtr list, int count, int flags, ref IntPtr bytes);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool UpdateProcThreadAttribute(IntPtr list, uint flags, IntPtr key, IntPtr value, IntPtr bytes, IntPtr previous, IntPtr returned);
    [DllImport("kernel32.dll")]
    static extern void DeleteProcThreadAttributeList(IntPtr list);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    static extern bool CreateProcessW(string application, StringBuilder command, IntPtr processAttributes, IntPtr threadAttributes,
        bool inherit, uint flags, IntPtr environment, string cwd, ref StartupInfoEx startup, out ProcessInfo process);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern IntPtr GetStdHandle(int id);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool SetHandleInformation(IntPtr handle, uint mask, uint flags);
    [DllImport("kernel32.dll")]
    static extern uint GetFileType(IntPtr handle);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern uint WaitForSingleObject(SafeFileHandle handle, uint milliseconds);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool GetExitCodeProcess(SafeFileHandle handle, out int exit);

    static void Check(bool passed) {
        if (!passed) throw new Win32Exception();
    }

    static string Quote(string arg) {
        var result = new StringBuilder("\"");
        int slashes = 0;
        foreach (char c in arg) {
            if (c == '\\') { slashes++; continue; }
            result.Append('\\', c == '"' ? slashes * 2 + 1 : slashes).Append(c);
            slashes = 0;
        }
        return result.Append('\\', slashes * 2).Append('"').ToString();
    }

    static int Run(string[] args, IntPtr extra) {
        var stdio = new[] { GetStdHandle(-10), GetStdHandle(-11), GetStdHandle(-12) };
        var list = extra == IntPtr.Zero ? stdio : stdio.Concat(new[] { extra }).ToArray();
        if (!list.SequenceEqual(stdio) || stdio.Distinct().Count() != 3 || stdio.Any(h => GetFileType(h) != 3))
            return 25; // Refuse an inheritance list other than the three standard pipes.
        foreach (var pipe in stdio) Check(SetHandleInformation(pipe, 1, 1));

        IntPtr size = IntPtr.Zero;
        InitializeProcThreadAttributeList(IntPtr.Zero, 1, 0, ref size);
        Check(size != IntPtr.Zero);
        var attributes = Marshal.AllocHGlobal(size);
        var value = Marshal.AllocHGlobal(list.Length * IntPtr.Size);
        bool initialized = false;
        try {
            Check(InitializeProcThreadAttributeList(attributes, 1, 0, ref size));
            initialized = true;
            Marshal.Copy(list, 0, value, list.Length);
            // Pass the validated list to the kernel; other inheritable handles are not copied.
            Check(UpdateProcThreadAttribute(attributes, 0, new IntPtr(0x20002), value,
                new IntPtr(list.Length * IntPtr.Size), IntPtr.Zero, IntPtr.Zero));
            var startup = new StartupInfoEx { attributes = attributes, startup = new StartupInfo {
                size = Marshal.SizeOf(typeof(StartupInfoEx)), flags = 0x100, // STARTF_USESTDHANDLES
                input = stdio[0], output = stdio[1], error = stdio[2],
            }};
            var command = new StringBuilder(String.Join(" ", args.Skip(3).Select(Quote)));
            ProcessInfo child;
            Check(CreateProcessW(args[3], command, IntPtr.Zero, IntPtr.Zero, true,
                0x08080000, IntPtr.Zero, null, ref startup, out child)); // EXTENDED_STARTUPINFO_PRESENT | CREATE_NO_WINDOW
            using (var process = new SafeFileHandle(child.process, true))
            using (var thread = new SafeFileHandle(child.thread, true)) {
                int exit;
                Check(WaitForSingleObject(process, 0xffffffff) == 0);
                Check(GetExitCodeProcess(process, out exit));
                return exit;
            }
        } finally {
            if (initialized) DeleteProcThreadAttributeList(attributes);
            Marshal.FreeHGlobal(value);
            Marshal.FreeHGlobal(attributes);
        }
    }

    static int Main(string[] args) {
        try {
            // No child can start before the fixture supervisor attaches this launcher to its Job.
            while (!File.Exists(args[0])) Thread.Sleep(10);
            switch (args[1]) {
                case "none":
                    return Run(args, IntPtr.Zero);
                case "config":
                    using (var file = File.OpenRead(args[2])) {
                        var handle = file.SafeFileHandle.DangerousGetHandle();
                        Check(SetHandleInformation(handle, 1, 1));
                        return Run(args, handle);
                    }
                case "socket":
                    using (var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)) {
                        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
                        Check(SetHandleInformation(socket.Handle, 1, 1));
                        return Run(args, socket.Handle);
                    }
                default:
                    throw new ArgumentException("unexpected Checker fixture mode");
            }
        } catch (Exception error) {
            Console.Error.WriteLine(error.Message);
            return 26;
        }
    }
}
