package main

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"text/template"
	"time"

	"github.com/spf13/cobra"
)

const (
	serviceLabel       = "com.mds-bd.outrunner"
	legacyServiceLabel = "sh.brew.outrunner"
)

var serviceCfg struct {
	Binary     string
	ConfigFile string
}

var serviceCmd = &cobra.Command{
	Use:   "service",
	Short: "Manage the outrunner launchd agent (macOS)",
	Long: `Manage outrunner as a launchd user agent on macOS. The agent starts at
login, restarts on exit, and logs to ~/Library/Logs/outrunner.log.

On Linux, use the systemd unit shipped with the deb/rpm packages instead.`,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		if runtime.GOOS != "darwin" {
			return errors.New("service commands are only supported on macOS; use the systemd unit on Linux")
		}
		return nil
	},
}

var serviceInstallCmd = &cobra.Command{
	Use:   "install",
	Short: "Install and start the launchd agent",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		return serviceInstall(cmd)
	},
}

var serviceUninstallCmd = &cobra.Command{
	Use:   "uninstall",
	Short: "Stop and remove the launchd agent",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		paths, err := resolveServicePaths()
		if err != nil {
			return err
		}
		bootout(serviceLabel)
		if err := os.Remove(paths.plist); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove %s: %w", paths.plist, err)
		}
		cmd.Printf("Removed %s\n", paths.plist)
		return nil
	},
}

var serviceRestartCmd = &cobra.Command{
	Use:   "restart",
	Short: "Restart the launchd agent (e.g. after upgrade or config change)",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		return launchctl(cmd, "kickstart", "-k", serviceTarget(serviceLabel))
	},
}

var serviceStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show launchd state of the agent",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		return launchctl(cmd, "print", serviceTarget(serviceLabel))
	},
}

func init() {
	f := serviceInstallCmd.Flags()
	f.StringVar(&serviceCfg.Binary, "binary", "", "outrunner binary for the agent to run (default: outrunner on PATH)")
	f.StringVar(&serviceCfg.ConfigFile, "config", "", "Config file path (default: <prefix>/etc/outrunner/config.yml next to the binary)")

	serviceCmd.AddCommand(serviceInstallCmd, serviceUninstallCmd, serviceRestartCmd, serviceStatusCmd)
	rootCmd.AddCommand(serviceCmd)
}

type servicePaths struct {
	plist string
	log   string
}

func resolveServicePaths() (servicePaths, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return servicePaths{}, fmt.Errorf("resolve home directory: %w", err)
	}
	return servicePaths{
		plist: filepath.Join(home, "Library", "LaunchAgents", serviceLabel+".plist"),
		log:   filepath.Join(home, "Library", "Logs", "outrunner.log"),
	}, nil
}

func serviceInstall(cmd *cobra.Command) error {
	paths, err := resolveServicePaths()
	if err != nil {
		return err
	}
	binary, err := resolveServiceBinary(serviceCfg.Binary)
	if err != nil {
		return err
	}
	configFile := serviceCfg.ConfigFile
	if configFile == "" {
		// <prefix>/bin/outrunner -> <prefix>/etc/outrunner/config.yml
		configFile = filepath.Join(filepath.Dir(filepath.Dir(binary)), "etc", "outrunner", "config.yml")
	}
	if configFile, err = filepath.Abs(configFile); err != nil {
		return fmt.Errorf("resolve config path: %w", err)
	}
	if _, err := os.Stat(configFile); err != nil {
		return fmt.Errorf("config file: %w", err)
	}

	plist, err := renderPlist(binary, configFile, paths.log)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(paths.plist), 0o755); err != nil {
		return fmt.Errorf("create LaunchAgents directory: %w", err)
	}
	if err := os.WriteFile(paths.plist, plist, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", paths.plist, err)
	}

	removeLegacyService(cmd, filepath.Dir(paths.plist))

	// Reinstall must replace a loaded agent; bootstrap fails with EIO while it is loaded.
	bootout(serviceLabel)
	if err := launchctl(cmd, "bootstrap", serviceDomain(), paths.plist); err != nil {
		return err
	}
	cmd.Printf("Installed %s\n  binary: %s\n  config: %s\n  logs:   %s\n", paths.plist, binary, configFile, paths.log)
	return nil
}

// resolveServiceBinary prefers the PATH entry (e.g. /opt/homebrew/bin/outrunner)
// over os.Executable, which may resolve to a versioned Caskroom path that
// disappears on upgrade.
func resolveServiceBinary(binary string) (string, error) {
	if binary == "" {
		if p, err := exec.LookPath("outrunner"); err == nil {
			binary = p
		} else if binary, err = os.Executable(); err != nil {
			return "", fmt.Errorf("resolve outrunner binary: %w", err)
		}
	}
	abs, err := filepath.Abs(binary)
	if err != nil {
		return "", fmt.Errorf("resolve binary path: %w", err)
	}
	return abs, nil
}

// removeLegacyService unloads the agent left behind by the former Homebrew
// formula's `brew services`, which would otherwise compete for scale set sessions.
func removeLegacyService(cmd *cobra.Command, agentsDir string) {
	legacy := filepath.Join(agentsDir, legacyServiceLabel+".plist")
	if _, err := os.Stat(legacy); err != nil {
		return
	}
	bootout(legacyServiceLabel)
	if err := os.Remove(legacy); err != nil {
		cmd.PrintErrf("warning: remove legacy agent %s: %v\n", legacy, err)
		return
	}
	cmd.Printf("Removed legacy agent %s\n", legacy)
}

var plistTemplate = template.Must(template.New("plist").Funcs(template.FuncMap{"xml": xmlEscape}).Parse(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{{xml .Label}}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{{xml .Binary}}</string>
    <string>--config</string>
    <string>{{xml .Config}}</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>{{xml .Path}}</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>10</integer>
  <key>ProcessType</key>
  <string>Interactive</string>
  <key>StandardOutPath</key>
  <string>{{xml .Log}}</string>
  <key>StandardErrorPath</key>
  <string>{{xml .Log}}</string>
</dict>
</plist>
`))

func renderPlist(binary, configFile, logFile string) ([]byte, error) {
	// launchd starts agents with a minimal PATH; provisioners shell out to docker/tart.
	path := strings.Join([]string{filepath.Dir(binary), "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin"}, ":")
	var buf bytes.Buffer
	err := plistTemplate.Execute(&buf, map[string]string{
		"Label":  serviceLabel,
		"Binary": binary,
		"Config": configFile,
		"Path":   path,
		"Log":    logFile,
	})
	if err != nil {
		return nil, fmt.Errorf("render plist: %w", err)
	}
	return buf.Bytes(), nil
}

func xmlEscape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func serviceDomain() string {
	return fmt.Sprintf("gui/%d", os.Getuid())
}

func serviceTarget(label string) string {
	return serviceDomain() + "/" + label
}

// bootout unloads label if loaded and waits until launchd has released it.
func bootout(label string) {
	target := serviceTarget(label)
	if exec.Command("launchctl", "print", target).Run() != nil {
		return
	}
	_ = exec.Command("launchctl", "bootout", target).Run()
	for range 50 {
		if exec.Command("launchctl", "print", target).Run() != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func launchctl(cmd *cobra.Command, args ...string) error {
	c := exec.Command("launchctl", args...)
	c.Stdout = cmd.OutOrStdout()
	c.Stderr = cmd.ErrOrStderr()
	if err := c.Run(); err != nil {
		return fmt.Errorf("launchctl %s: %w", strings.Join(args, " "), err)
	}
	return nil
}
