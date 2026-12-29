; Inno Setup script for the COPC Converter setup file. build_setup.py runs it:
;   ISCC.exe /DAppVersion=2.3 /DSourceDir=<folder to install> /O<out> setup.iss
; It installs for the current user, with no administrator rights; an administrator can choose "all users"
; in the first dialog.

#ifndef AppVersion
  #error Pass /DAppVersion=<version>
#endif
#ifndef SourceDir
  #error Pass /DSourceDir=<folder to install>
#endif
; Inno Setup 6.3 gave the 64-bit setting a new name
#if Ver >= EncodeVer(6,3,0)
  #define Cpu "x64compatible"
#else
  #define Cpu "x64"
#endif

[Setup]
; keep this AppId for every version: it is how a newer setup finds and replaces an older install
AppId={{BAFDDA5F-BA0B-4D52-9A68-7FA6A3CF44FB}
AppName=COPC Converter
AppVersion={#AppVersion}
AppVerName=COPC Converter {#AppVersion}
AppPublisher=Mustafa Mohammedain
VersionInfoVersion={#AppVersion}
DefaultDirName={autopf}\COPC Converter
DisableProgramGroupPage=yes
PrivilegesRequired=lowest
PrivilegesRequiredOverridesAllowed=dialog
ArchitecturesAllowed={#Cpu}
ArchitecturesInstallIn64BitMode={#Cpu}
MinVersion=10.0
SetupIconFile={#SourceDir}\app\COPC Converter.ico
UninstallDisplayIcon={app}\COPC Converter.exe
UninstallDisplayName=COPC Converter
OutputBaseFilename=COPC Converter {#AppVersion} Setup
Compression=lzma2/max
SolidCompression=yes
; Python checks its cached files against exact file times, so keep these as they are, in every time zone
TimeStampsInUTC=yes
TimeStampRounding=0
WizardStyle=modern
CloseApplications=yes

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"

[InstallDelete]
; an upgrade starts from clean app and python folders, so no file of an older version is left behind
Type: filesandordirs; Name: "{app}\app"
Type: filesandordirs; Name: "{app}\python"

[Files]
Source: "{#SourceDir}\*"; DestDir: "{app}"; Flags: recursesubdirs createallsubdirs ignoreversion

[Icons]
Name: "{autoprograms}\COPC Converter"; Filename: "{app}\COPC Converter.exe"
Name: "{autodesktop}\COPC Converter"; Filename: "{app}\COPC Converter.exe"; Tasks: desktopicon

[Run]
Filename: "{app}\COPC Converter.exe"; Description: "{cm:LaunchProgram,COPC Converter}"; Flags: nowait postinstall skipifsilent

[UninstallDelete]
; files Python may have written while running. Settings in %APPDATA%\COPC Converter are kept.
Type: filesandordirs; Name: "{app}\app"
Type: filesandordirs; Name: "{app}\python"
