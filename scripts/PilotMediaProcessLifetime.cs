using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

// A task stop can terminate PowerShell without running its finally block.
// Windows then closes this handle and stops the media worker in the job.
public sealed class PilotMediaProcessLifetime : IDisposable
{
    private const uint KillOnJobClose = 0x00002000;
    private const int ExtendedLimitInformation = 9;
    private readonly SafeFileHandle job;

    public PilotMediaProcessLifetime()
    {
        job = CreateJobObject(IntPtr.Zero, null);
        var limits = new ExtendedLimits
        {
            Basic = new BasicLimits { Flags = KillOnJobClose }
        };
        if (!job.IsInvalid &&
            SetInformationJobObject(job, ExtendedLimitInformation, ref limits,
                (uint)Marshal.SizeOf<ExtendedLimits>()))
        {
            return;
        }
        var error = new Win32Exception(Marshal.GetLastWin32Error());
        job.Dispose();
        throw error;
    }

    public void Attach(Process child)
    {
        if (child.HasExited || AssignProcessToJobObject(job, child.SafeHandle))
        {
            return;
        }
        var error = new Win32Exception(Marshal.GetLastWin32Error());
        if (!child.HasExited)
        {
            throw error;
        }
    }

    public void Dispose() { job.Dispose(); }

    [StructLayout(LayoutKind.Sequential)]
    private struct BasicLimits
    {
        public long PerProcessTime;
        public long PerJobTime;
        public uint Flags;
        public UIntPtr MinWorkingSet;
        public UIntPtr MaxWorkingSet;
        public uint ActiveProcesses;
        public UIntPtr Affinity;
        public uint Priority;
        public uint Scheduling;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct IoCounters
    {
        public ulong ReadOperations, WriteOperations, OtherOperations;
        public ulong ReadBytes, WriteBytes, OtherBytes;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct ExtendedLimits
    {
        public BasicLimits Basic;
        public IoCounters Counters;
        public UIntPtr ProcessMemory, JobMemory, PeakProcessMemory, PeakJobMemory;
    }

    [DllImport("kernel32.dll", EntryPoint = "CreateJobObjectW", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateJobObject(IntPtr attributes, string name);

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool SetInformationJobObject(SafeFileHandle jobHandle, int informationClass,
        ref ExtendedLimits limits, uint length);

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool AssignProcessToJobObject(SafeFileHandle jobHandle, SafeProcessHandle process);
}
