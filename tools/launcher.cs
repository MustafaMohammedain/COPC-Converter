// COPC Converter.exe: starts the Python that comes with the app, without a console window. Point clouds,
// folders or an AOI dropped on the exe (or on its shortcut) are passed on.
// Compiled by build_setup.py with the C# compiler that is part of Windows (csc.exe, .NET Framework 4).
using System;
using System.Diagnostics;
using System.IO;
using System.Reflection;
using System.Text;
using System.Windows.Forms;

[assembly: AssemblyTitle("COPC Converter")]
[assembly: AssemblyProduct("COPC Converter")]
[assembly: AssemblyCompany("Mustafa Mohammedain")]
[assembly: AssemblyVersion("0.0.0.0")]      // replaced by build_setup.py
[assembly: AssemblyFileVersion("0.0.0.0")]

static class Launcher
{
    const string Name = "COPC Converter";

    [STAThread]
    static int Main(string[] args)
    {
        string here = AppDomain.CurrentDomain.BaseDirectory;
        string root = Path.Combine(here, "python");
        string python = Path.Combine(root, "pythonw.exe");
        string app = Path.Combine(Path.Combine(here, "app"), "COPC_Converter (copclib).pyw");
        if (!File.Exists(python) || !File.Exists(app))
            return Fail("Some files of COPC Converter are missing. Install it again with the setup file.");

        // Only its own Python counts, whatever is set on this PC
        foreach (string name in new[] { "PYTHONHOME", "PYTHONPATH", "PYTHONSTARTUP", "TCL_LIBRARY", "TK_LIBRARY" })
            Environment.SetEnvironmentVariable(name, null);
        Environment.SetEnvironmentVariable("COPC_ENGINE", "bundle");
        Environment.SetEnvironmentVariable("PYTHONNOUSERSITE", "1");
        string lib = Path.Combine(root, "Library");
        Environment.SetEnvironmentVariable("PATH", root + Path.PathSeparator + Path.Combine(lib, "bin") +
                                           Path.PathSeparator + Environment.GetEnvironmentVariable("PATH"));

        var cmd = new StringBuilder(Quote(app));
        foreach (string a in args)
        {
            string s = a;
            if (!a.StartsWith("--") && (File.Exists(a) || Directory.Exists(a)))
                s = Path.GetFullPath(a);
            cmd.Append(' ').Append(Quote(s));
        }
        var psi = new ProcessStartInfo(python, cmd.ToString());
        psi.UseShellExecute = false;
        psi.WorkingDirectory = here;
        try
        {
            using (Process p = Process.Start(psi))
            {
                if (p.WaitForExit(1500) && p.ExitCode != 0)
                    return Fail("COPC Converter stopped while starting (code " + p.ExitCode + ").\n\n" +
                                "Antivirus may have removed one of its files. Install it again with the setup file.");
            }
        }
        catch (Exception e)
        {
            return Fail("COPC Converter could not start:\n\n" + e.Message);
        }
        return 0;
    }

    static int Fail(string text)
    {
        MessageBox.Show(text, Name, MessageBoxButtons.OK, MessageBoxIcon.Error);
        return 1;
    }

    // Quote one argument the way CommandLineToArgvW reads it back.
    static string Quote(string s)
    {
        if (s.Length > 0 && s.IndexOfAny(new[] { ' ', '\t', '"' }) < 0)
            return s;
        var sb = new StringBuilder("\"");
        int slashes = 0;
        foreach (char c in s)
        {
            if (c == '\\') { slashes++; continue; }
            if (c == '"') sb.Append('\\', slashes * 2 + 1);
            else sb.Append('\\', slashes);
            slashes = 0;
            sb.Append(c);
        }
        sb.Append('\\', slashes * 2).Append('"');
        return sb.ToString();
    }
}
