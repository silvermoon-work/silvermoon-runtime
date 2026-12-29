$ErrorActionPreference = 'Stop'
Add-Type -Path (Join-Path $PSScriptRoot 'windows-checker-launcher.cs') -OutputAssembly $args[0] -OutputType ConsoleApplication
Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Threading;
using Microsoft.Win32.SafeHandles;

public static class FixtureJob {
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern SafeFileHandle CreateJobObject(IntPtr attributes, string name);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern SafeFileHandle OpenProcess(uint access, bool inherit, int pid);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool SetInformationJobObject(SafeFileHandle job, int type, byte[] info, int length);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool AssignProcessToJobObject(SafeFileHandle job, SafeFileHandle process);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool QueryInformationJobObject(SafeFileHandle job, int type, byte[] info, int length, IntPtr returned);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool TerminateJobObject(SafeFileHandle job, uint exitCode);

    static void Check(bool success) {
        if (!success) throw new Win32Exception();
    }

    public static SafeFileHandle Attach(int pid) {
        var job = CreateJobObject(IntPtr.Zero, null);
        try {
            Check(!job.IsInvalid);
            // JOBOBJECT_EXTENDED_LIMIT_INFORMATION (Windows x64).
            var limits = new byte[144];
            BitConverter.GetBytes(0x2000u).CopyTo(limits, 16); // KILL_ON_JOB_CLOSE
            Check(SetInformationJobObject(job, 9, limits, limits.Length));
            using (var process = OpenProcess(0x101, false, pid)) { // TERMINATE | SET_QUOTA
                Check(!process.IsInvalid);
                Check(AssignProcessToJobObject(job, process));
            }
            return job;
        } catch {
            job.Dispose();
            throw;
        }
    }

    public static bool Stop(SafeFileHandle job) {
        var accounting = new byte[48]; // JOBOBJECT_BASIC_ACCOUNTING_INFORMATION
        for (int attempt = 0; attempt < 105; attempt++) {
            Check(QueryInformationJobObject(job, 1, accounting, accounting.Length, IntPtr.Zero));
            if (BitConverter.ToUInt32(accounting, 40) == 0) return true; // ActiveProcesses
            if (attempt == 5) Check(TerminateJobObject(job, 1));
            Thread.Sleep(20);
        }
        return false;
    }
}
'@

$jobs = @{}
[Console]::WriteLine('ready')
try {
    while ($null -ne ($line = [Console]::ReadLine())) {
        $action, $key, $processId = $line.Split(' ')
        try {
            if ($action -eq 'attach') {
                $jobs.Add($key, [FixtureJob]::Attach([int]$processId))
                [Console]::WriteLine('ok')
            } elseif ($action -eq 'stop' -and $jobs.ContainsKey($key)) {
                try {
                    if ([FixtureJob]::Stop($jobs[$key])) {
                        [Console]::WriteLine('ok')
                    } else {
                        [Console]::WriteLine('error: job did not drain')
                    }
                } finally {
                    $jobs[$key].Dispose()
                    $jobs.Remove($key)
                }
            } else {
                [Console]::WriteLine('error: invalid job request')
            }
        } catch {
            [Console]::WriteLine("error: $($_.Exception.Message)")
        }
    }
} finally {
    foreach ($job in $jobs.Values) { $job.Dispose() }
}
