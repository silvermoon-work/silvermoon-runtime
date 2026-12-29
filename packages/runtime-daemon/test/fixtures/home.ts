import { execFileSync } from "node:child_process";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export async function makeTestHome(prefix: string): Promise<string> {
  const home = await mkdtemp(join(tmpdir(), prefix));
  if (process.platform !== "win32") return home;

  // An elevated runner can default the owner of either directory to Administrators.
  const script = `
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'
    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User
    foreach ($path in @($env:SM_TEST_HOME, [IO.Path]::Combine($env:SM_TEST_HOME, 'run'))) {
      $acl = [Security.AccessControl.DirectorySecurity]::new()
      $acl.SetOwner($sid)
      $acl.SetAccessRuleProtection($true, $false)
      $rule = [Security.AccessControl.FileSystemAccessRule]::new(
        $sid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow')
      $acl.AddAccessRule($rule)
      [IO.Directory]::SetAccessControl($path, $acl)
    }
  `;
  try {
    await mkdir(join(home, "run"));
    execFileSync(
      "powershell.exe",
      [
        "-NoProfile",
        "-NonInteractive",
        "-EncodedCommand",
        Buffer.from(script, "utf16le").toString("base64"),
      ],
      { env: { ...process.env, SM_TEST_HOME: home }, windowsHide: true },
    );
    return home;
  } catch (error) {
    await rm(home, { recursive: true, force: true });
    throw error;
  }
}
