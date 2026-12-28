"""Submit a local operation slip. Spooler acceptance does not confirm paper output."""

import base64
import json
import os
import re
import subprocess
import sys
import unicodedata


class PrinterUnavailable(RuntimeError):
    """No submission was attempted. Only this failure is safe to retry."""


_TITLE = "远程操作记录"
_FIELDS = (
    ("操作时间", "time"), ("站点名称", "site"), ("网关编号", "gatewayId"),
    ("操作人员", "operator"), ("设备名称", "device"), ("测点编号", "pointId"),
    ("操作前状态", "expected"), ("目标状态", "target"), ("操作原因", "reason"),
    ("执行状态", "status"), ("回读结果", "detail"), ("请求编号", "requestId"),
)
_VIRTUAL = r"pdf|xps|onenote|fax|传真|虚拟打印|print to file|promptport:|file:|nul:"
_UNCERTAIN = "打印提交结果不明，请核对系统打印队列和纸质记录。"


def format_record(record: dict) -> str:
    """Use the same bounded, plain text rows for preview and both print paths."""
    rows = [_TITLE]
    for label, key in _FIELDS:
        value = str(record.get(key, ""))
        value = "".join(c if c.isprintable() else " " for c in value).strip() or "—"
        if len(value) > 128:
            value = value[:128] + "…"
        line, width = label + "：", 0
        for char in value:
            size = 2 if unicodedata.east_asian_width(char) in "WF" else 1
            if width + size > 48:
                rows.append(line)
                line, width = "　" * 5, 0
            line += char
            width += size
        rows.append(line)
    return "\n".join(rows) + "\n"


# The script is constant. Only ASCII-escaped JSON travels on stdin, independent
# of the Windows console code page. Mark failure as retryable only before Print.
_WINDOWS_SCRIPT = r"""
$ErrorActionPreference = 'Stop'
try {
    Add-Type -AssemblyName System.Drawing
    $job = [Console]::In.ReadToEnd() | ConvertFrom-Json
    $doc = [System.Drawing.Printing.PrintDocument]::new()
    $settings = $doc.PrinterSettings
    $name = if ($job.printer) { $job.printer } else { $settings.PrinterName }
    $queue = @(Get-Printer | Where-Object { $_.Name -eq $name })
    if ($queue.Count -ne 1) { throw 'missing queue' }
    $queue = $queue[0]
    if ($queue.Name -match $job.blocked -or $queue.DriverName -match $job.blocked -or
        $queue.PortName -match $job.blocked) { throw 'virtual queue' }
    $settings.PrinterName = $queue.Name
    if (-not $settings.IsValid) { throw 'invalid queue' }
    $settings.PrintToFile = $false
    $doc.PrintController = [System.Drawing.Printing.StandardPrintController]::new()
    $doc.DocumentName = $job.lines[0]
    $page = $doc.DefaultPageSettings
    $page.Landscape = $false
    $page.Margins = [System.Drawing.Printing.Margins]::new(65,65,65,65)
    $a4 = $settings.PaperSizes | Where-Object { $_.Kind -eq 'A4' } | Select-Object -First 1
    if ($a4) { $page.PaperSize = $a4 }
    $families = [System.Drawing.FontFamily]::Families.Name
    $family = 'Microsoft YaHei','SimSun','SimHei','Noto Sans CJK SC' |
        Where-Object { $families -contains $_ } | Select-Object -First 1
    if (-not $family) { throw 'missing Chinese font' }
    $title = [System.Drawing.Font]::new($family,16,[System.Drawing.FontStyle]::Bold)
    $body = [System.Drawing.Font]::new($family,10)
    $black = [System.Drawing.Brushes]::Black
    $script:row = 1
    $doc.add_PrintPage({
        param($sender,$e)
        $g = $e.Graphics
        $box = $e.MarginBounds
        $x = $box.Left
        $y = $box.Top
        $g.DrawString($job.lines[0],$title,$black,$x,$y)
        $g.DrawLine([System.Drawing.Pens]::Black,$x,($y+37),$box.Right,($y+37))
        $y += 51
        while ($script:row -lt $job.lines.Count -and $y+26 -le $box.Bottom) {
            $g.DrawString($job.lines[$script:row],$body,$black,$x,$y)
            $script:row++
            $y += 26
        }
        $e.HasMorePages = $script:row -lt $job.lines.Count
    })
    if ($page.Bounds.Width -lt 800 -or $page.Bounds.Height -lt 1000) { throw 'paper too small' }
} catch {
    [Console]::WriteLine('UNAVAILABLE')
    exit 2
}
$doc.Print()
[Console]::WriteLine('SUBMITTED')
"""


def _submit(args, data, **options):
    try:
        return subprocess.run(args, input=data, capture_output=True, timeout=30, **options)
    except (FileNotFoundError, PermissionError) as exc:
        raise PrinterUnavailable("无法启动系统打印程序。") from exc
    except (subprocess.TimeoutExpired, OSError) as exc:
        raise RuntimeError(_UNCERTAIN) from exc


def _windows(text, printer):
    powershell = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32",
                              "WindowsPowerShell", "v1.0", "powershell.exe")
    script = base64.b64encode(_WINDOWS_SCRIPT.encode("utf-16le")).decode("ascii")
    data = json.dumps(dict(printer=printer, lines=text.splitlines(), blocked=_VIRTUAL)).encode("ascii")
    result = _submit([powershell, "-NoProfile", "-NonInteractive", "-EncodedCommand", script],
                     data, creationflags=subprocess.CREATE_NO_WINDOW)
    if result.returncode == 2 and result.stdout.strip() == b"UNAVAILABLE":
        raise PrinterUnavailable("无法准备打印，请检查实体打印机、纸张、中文字体和打印服务。")
    if result.returncode or result.stdout.strip() != b"SUBMITTED":
        raise RuntimeError(_UNCERTAIN)


def _cups(text, printer):
    # Resolve and pin the default before submitting, so a change of default
    # cannot redirect the job to an unchecked queue.
    env = dict(os.environ, LC_ALL="C")
    try:
        info = subprocess.run(["lpstat", "-v"] if printer else ["lpstat", "-d", "-v"],
                              capture_output=True, timeout=10, env=env, check=True)
    except (OSError, subprocess.SubprocessError) as exc:
        raise PrinterUnavailable("无法查询 CUPS 打印队列。") from exc
    listing = info.stdout.decode("utf-8", errors="replace")
    if not printer:
        default = re.search(r"^system default destination: (.+)$", listing, re.M)
        printer = default[1] if default else ""
    device = re.search(r"^device for " + re.escape(printer) + r": (.+)$", listing, re.M)
    if not device or printer.startswith("-") or re.search(_VIRTUAL, printer + " " + device[1], re.I):
        raise PrinterUnavailable("请指定已安装的实体打印队列。")
    result = _submit(["lp", "-d", printer, "-t", text.splitlines()[0], "-o", "media=A4",
                      "-o", "document-format=text/plain"], text.encode("utf-8"))
    if result.returncode:
        raise RuntimeError(_UNCERTAIN)


def print_record(record: dict, printer: str = "", *, test_page=False) -> None:
    """Submit once to an installed printer. Never retry an ambiguous result."""
    if not printer.isprintable() or re.search(_VIRTUAL, printer, re.I):
        raise PrinterUnavailable("请选择实体打印机。")
    text = format_record(record)
    if test_page:
        text = text.replace(_TITLE, "打印校验页 · 无设备操作", 1)
    if sys.platform == "win32":
        _windows(text, printer)
    elif sys.platform.startswith("linux"):
        _cups(text, printer)
    else:
        raise PrinterUnavailable("仅支持 Windows 系统打印和 Linux CUPS。")
