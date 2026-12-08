using System;
using System.Diagnostics;
using System.Drawing;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using System.Web.Script.Serialization;
using System.Windows.Forms;
using Microsoft.Web.WebView2.Core;
using Microsoft.Web.WebView2.WinForms;

internal static class Program
{
    [DllImport("user32.dll")]
    private static extern bool ShowWindowAsync(IntPtr window, int command);

    [DllImport("user32.dll")]
    private static extern bool SetForegroundWindow(IntPtr window);

    [STAThread]
    private static void Main()
    {
        bool firstWindow;
        using (var instance = new Mutex(true, @"Local\MultiHubDesktop", out firstWindow))
        {
            if (!firstWindow)
            {
                foreach (var process in Process.GetProcessesByName("MultiHub"))
                {
                    using (process)
                    {
                        var window = process.MainWindowHandle;
                        if (window == IntPtr.Zero) continue;
                        ShowWindowAsync(window, 9);
                        SetForegroundWindow(window);
                        break;
                    }
                }
                return;
            }

            Application.EnableVisualStyles();
            Application.SetCompatibleTextRenderingDefault(false);
            Application.Run(new HubWindow());
        }
    }
}

internal sealed class HubWindow : Form
{
    private readonly WebView2 view = new WebView2 { Dock = DockStyle.Fill, Visible = false };
    private readonly Label status = new Label { Dock = DockStyle.Fill, TextAlign = ContentAlignment.MiddleCenter };
    private readonly JavaScriptSerializer json = new JavaScriptSerializer();
    private Uri hubUrl;

    internal HubWindow()
    {
        Text = "Multi Hub · 多中枢协作";
        StartPosition = FormStartPosition.CenterScreen;
        ClientSize = new Size(1360, 880);
        MinimumSize = new Size(850, 640);
        AutoScaleMode = AutoScaleMode.Dpi;
        BackColor = Color.FromArgb(16, 20, 27);
        ForeColor = Color.FromArgb(224, 233, 247);
        status.Text = "正在连接 Multi Hub 本机服务…";
        status.Font = new Font("Microsoft YaHei UI", 12F);
        Controls.Add(view);
        Controls.Add(status);
        Shown += async (sender, args) => await LoadHubAsync();
    }

    private async Task LoadHubAsync()
    {
        try
        {
            hubUrl = await StartServiceAsync();
            if (IsDisposed) return;
            string profile = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
                                          "Multi Hub", "WebView2");
            var environment = await CoreWebView2Environment.CreateAsync(null, profile);
            if (IsDisposed) return;
            await view.EnsureCoreWebView2Async(environment);
            if (IsDisposed) return;

            view.CoreWebView2.NavigationStarting += (sender, e) => e.Cancel = !FromHub(e.Uri);
            view.CoreWebView2.NewWindowRequested += (sender, e) => e.Handled = true;
            view.CoreWebView2.WebMessageReceived += ReceiveDesktopAction;
            view.CoreWebView2.NavigationCompleted += (sender, e) =>
            {
                if (e.IsSuccess)
                {
                    status.Hide();
                    view.Show();
                }
                else
                {
                    status.Text = "加载 Multi Hub 失败（" + e.WebErrorStatus + "）。请关闭窗口后重开。";
                    view.Hide();
                    status.Show();
                }
            };
            view.CoreWebView2.Navigate(hubUrl.AbsoluteUri);
        }
        catch (Exception error)
        {
            if (!IsDisposed) status.Text = "Multi Hub 启动失败\n\n" + error.Message;
        }
    }

    private async Task<Uri> StartServiceAsync()
    {
        string bin = AppDomain.CurrentDomain.BaseDirectory;
        string root = Path.GetFullPath(Path.Combine(bin, "..", ".."));
        var start = new ProcessStartInfo
        {
            FileName = File.ReadAllText(Path.Combine(bin, "python-path.txt")).Trim(),
            Arguments = "-B -X utf8 -m multi_hub up",
            WorkingDirectory = root,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardOutputEncoding = System.Text.Encoding.UTF8,
            StandardErrorEncoding = System.Text.Encoding.UTF8,
        };
        using (var process = Process.Start(start))
        {
            var outputTask = process.StandardOutput.ReadToEndAsync();
            var errorTask = process.StandardError.ReadToEndAsync();
            await Task.Run(() => process.WaitForExit());
            string output = await outputTask;
            string error = await errorTask;
            if (process.ExitCode != 0) throw new InvalidOperationException(error.Trim());
            var result = json.DeserializeObject(output) as System.Collections.Generic.Dictionary<string, object>;
            if (result == null || !result.ContainsKey("url") || !object.Equals(result["ready"], true))
                throw new InvalidOperationException("本机服务未就绪。查看 multi-hub/data/logs 中的启动日志。");
            var url = new Uri((string)result["url"]);
            if (!url.IsLoopback || url.Scheme != Uri.UriSchemeHttp)
                throw new InvalidOperationException("桌面端需要使用本机回环地址的 Hub 服务。");
            return url;
        }
    }

    private bool FromHub(string address)
    {
        Uri source;
        return Uri.TryCreate(address, UriKind.Absolute, out source) && source.IsLoopback &&
               source.GetLeftPart(UriPartial.Authority) == hubUrl.GetLeftPart(UriPartial.Authority);
    }

    private void ReceiveDesktopAction(object sender, CoreWebView2WebMessageReceivedEventArgs e)
    {
        if (!FromHub(e.Source)) return;
        // Defer native dialogs until WebView2 has returned from its event callback.
        var message = json.Deserialize<DesktopAction>(e.WebMessageAsJson);
        if (message != null) BeginInvoke(new Action(() => HandleDesktopAction(message)));
    }

    private void HandleDesktopAction(DesktopAction message)
    {
        string path;
        switch (message.action)
        {
            case "pick-project":
                using (var dialog = new FolderBrowserDialog { Description = "选择任务工作目录", ShowNewFolderButton = true })
                {
                    if (Directory.Exists(message.path)) dialog.SelectedPath = message.path;
                    if (dialog.ShowDialog(this) != DialogResult.OK) return;
                    path = dialog.SelectedPath;
                }
                break;
            case "pick-task":
                using (var dialog = new OpenFileDialog { Title = "选择任务文件", Filter = "任务文件 (*.md;*.txt)|*.md;*.txt|所有文件 (*.*)|*.*" })
                {
                    if (Directory.Exists(message.path)) dialog.InitialDirectory = message.path;
                    if (dialog.ShowDialog(this) != DialogResult.OK) return;
                    path = dialog.FileName;
                }
                break;
            case "open-run-folder":
                if (Path.IsPathRooted(message.path) && Directory.Exists(message.path))
                    Process.Start("explorer.exe", "\"" + message.path + "\"");
                else
                    MessageBox.Show(this, "找不到这个运行目录。", Text, MessageBoxButtons.OK, MessageBoxIcon.Information);
                return;
            default:
                return;
        }
        view.CoreWebView2.PostWebMessageAsJson(json.Serialize(new { action = message.action, path = path }));
    }

    private sealed class DesktopAction
    {
        public DesktopAction() { }
        public string action { get; set; }
        public string path { get; set; }
    }
}
