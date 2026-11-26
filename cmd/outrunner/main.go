package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	outrunner "github.com/NetwindHQ/gha-outrunner"
	"github.com/NetwindHQ/gha-outrunner/provisioner/docker"
	"github.com/NetwindHQ/gha-outrunner/provisioner/libvirt"
	"github.com/NetwindHQ/gha-outrunner/provisioner/tart"
	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
)

// version is set at build time by GoReleaser via ldflags.
var version = "dev"

var cfg struct {
	URL        string
	Token      string
	MaxRunners int
	ConfigFile string
}

var rootCmd = &cobra.Command{
	Use:     "outrunner",
	Short:   "Ephemeral GitHub Actions runners, no Kubernetes required",
	Version: version,
	Long: `outrunner provisions ephemeral Docker containers and/or VMs for each
GitHub Actions job. It uses the scaleset API to register as an autoscaling
runner group, then creates and destroys runner environments on demand.

Each runner definition in the config file gets its own scale set. GitHub
routes jobs to the correct scale set based on labels. Local runner groups
share process-local capacity without changing GitHub runner groups.`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx, cancel := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		return run(ctx)
	},
}

func init() {
	f := rootCmd.Flags()
	f.StringVar(&cfg.URL, "url", "", "Repository or org URL (overrides config file)")
	f.StringVar(&cfg.Token, "token", "", "GitHub PAT (overrides GITHUB_TOKEN env var and config)")
	f.IntVar(&cfg.MaxRunners, "max-runners", 2, "Default max concurrent runners per scale set")
	f.StringVar(&cfg.ConfigFile, "config", "/etc/outrunner/config.yml", "Config file path (YAML)")
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context) (returnErr error) {
	logger := slog.New(outrunner.NewSimpleHandler(os.Stdout, slog.LevelInfo))
	listenerLogger := slog.New(outrunner.NewSimpleHandler(os.Stdout, slog.LevelWarn))
	log.SetOutput(io.Discard)

	config, err := outrunner.LoadConfig(cfg.ConfigFile)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger.Info("Loaded config", slog.Int("runners", len(config.Runners)))

	// Resolve authentication per runner and deduplicate clients by credential identity.
	type clientKey struct{ url, authIdentity string }
	clients := make(map[clientKey]*scaleset.Client)

	type resolvedRunner struct {
		name          string
		runner        outrunner.RunnerConfig
		maxRunners    int
		runnerGroupID int
		key           clientKey
		group         *outrunner.GroupScheduler
	}
	groups := make(map[string]*outrunner.GroupScheduler)
	var resolved []resolvedRunner

	names := make([]string, 0, len(config.Runners))
	for name := range config.Runners {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		runner := config.Runners[name]
		url, err := outrunner.ResolveRunnerURL(cfg.URL, config, &runner)
		if err != nil {
			return fmt.Errorf("runner %s: %w", name, err)
		}
		auth, err := outrunner.ResolveRunnerAuth(cfg.Token, config, &runner)
		if err != nil {
			return fmt.Errorf("runner %s: %w", name, err)
		}
		runnerGroupID, err := outrunner.ResolveRunnerGroupID(config, &runner)
		if err != nil {
			return fmt.Errorf("runner %s: %w", name, err)
		}

		maxRunners := runner.MaxRunners
		if maxRunners == 0 {
			maxRunners = cfg.MaxRunners
		}
		var group *outrunner.GroupScheduler
		if runner.Group != "" {
			group = groups[runner.Group]
			if group == nil {
				group, err = outrunner.NewGroupScheduler(config.Groups[runner.Group].MaxRunners)
				if err != nil {
					return fmt.Errorf("group %s: %w", runner.Group, err)
				}
				groups[runner.Group] = group
			}
			if err := group.RegisterPool(name, maxRunners); err != nil {
				return fmt.Errorf("runner %s: register group pool: %w", name, err)
			}
		}

		key := clientKey{url: url, authIdentity: auth.Identity}
		if _, ok := clients[key]; !ok {
			httpOptions := outrunner.GitHubHTTPOptions(logger.WithGroup("github"))
			c, err := outrunner.NewScaleSetClient(url, auth, httpOptions...)
			if err != nil {
				return fmt.Errorf("runner %s: create scaleset client: %w", name, err)
			}
			clients[key] = c
			logger.Info("Created scaleset client", slog.String("url", url))
		}

		resolved = append(resolved, resolvedRunner{
			name:          name,
			runner:        runner,
			maxRunners:    maxRunners,
			runnerGroupID: runnerGroupID,
			key:           key,
			group:         group,
		})
	}
	// Reconcile all Tart resources once, after every configured base image is
	// known and before any worker can provision a runner.
	var tartPrefixes, tartBases []string
	for _, r := range resolved {
		if r.runner.Tart != nil {
			tartPrefixes = append(tartPrefixes, r.name+"-")
			tartBases = append(tartBases, r.runner.Tart.Image)
		}
	}
	var tartHostLock io.Closer
	if len(tartPrefixes) > 0 {
		var err error
		tartHostLock, err = tart.AcquireHost()
		if err != nil {
			return fmt.Errorf("acquire Tart host lock: %w", err)
		}
		defer func() {
			if err := tartHostLock.Close(); err != nil {
				returnErr = errors.Join(returnErr, fmt.Errorf("release Tart host lock: %w", err))
			}
		}()

		tartProvisioner := tart.New(logger.WithGroup("tart"))
		reconcileCtx, reconcileCancel := context.WithTimeout(ctx, 2*time.Minute)
		reconcileErr := tartProvisioner.Reconcile(reconcileCtx, tartPrefixes, tartBases)
		reconcileCancel()
		closeErr := tartProvisioner.Close()
		if reconcileErr != nil {
			reconcileErr = fmt.Errorf("reconcile Tart runners: %w", reconcileErr)
		}
		if closeErr != nil {
			closeErr = fmt.Errorf("close Tart provisioner after reconciliation: %w", closeErr)
		}
		if reconcileErr != nil || closeErr != nil {
			return errors.Join(reconcileErr, closeErr)
		}
	}

	g, ctx := errgroup.WithContext(ctx)
	for _, r := range resolved {
		client := clients[r.key]
		g.Go(func() error {
			return runWorker(ctx, logger, listenerLogger, client, r.name, &r.runner, r.maxRunners, r.group, r.runnerGroupID)
		})
	}

	err = g.Wait()
	if err != nil {
		return err
	}

	logger.Info("Shut down cleanly")
	return nil
}

func runWorker(ctx context.Context, logger, listenerLogger *slog.Logger, client *scaleset.Client, name string, runner *outrunner.RunnerConfig, maxRunners int, group *outrunner.GroupScheduler, runnerGroupID int) (returnErr error) {
	logger = logger.With(slog.String("scaleSet", name))

	// Create provisioner
	prov, err := createProvisioner(logger, runner)
	if err != nil {
		return fmt.Errorf("runner %s: %w", name, err)
	}
	defer func() {
		if err := prov.Close(); err != nil {
			returnErr = errors.Join(returnErr, fmt.Errorf("runner %s: close provisioner: %w", name, err))
		}
	}()

	// Tart orphan cleanup is reconciled globally before workers start; libvirt
	// retains its per-worker cleanup behavior.
	if runner.ProviderType() != "tart" {
		cleanupOrphans(logger, prov, name)
	}

	// Build labels
	var labels []scaleset.Label
	for _, l := range runner.Labels {
		labels = append(labels, scaleset.Label{Name: l, Type: "User"})
	}

	// Get or create scale set
	logger.Info("Looking for scale set")
	scaleSet, err := getOrCreateScaleSet(ctx, logger, client, runnerGroupID, name, labels)
	if err != nil {
		return fmt.Errorf("runner %s: %w", name, err)
	}
	logger.Info("Scale set ready", slog.Int("id", scaleSet.ID))

	// Scale sets are reused across restarts. No deletion on shutdown.

	// Create message session
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = uuid.NewString()
	}

	var sessionOptions []scaleset.HTTPOption
	if group != nil {
		sessionOptions = append(sessionOptions, scaleset.WithLogger(listenerLogger.WithGroup("listener.http")))
		sessionOptions = append(sessionOptions, outrunner.GroupedPollHTTPOption(listenerLogger.WithGroup("listener.http")))
	} else {
		sessionOptions = outrunner.GitHubHTTPOptions(listenerLogger.WithGroup("listener.http"))
	}
	sessionClient, err := client.MessageSessionClient(ctx, scaleSet.ID, hostname, sessionOptions...)
	if err != nil {
		return fmt.Errorf("runner %s: create message session: %w", name, err)
	}
	defer func() {
		if err := sessionClient.Close(context.Background()); err != nil {
			returnErr = errors.Join(returnErr, fmt.Errorf("runner %s: close message session: %w", name, err))
		}
	}()

	// Create listener
	var messageClient listener.Client = sessionClient
	listenerMax := maxRunners
	if group != nil {
		messageClient = outrunner.NewGroupMessageClient(sessionClient, group, name)
		listenerMax = 0
	}
	l, err := listener.New(messageClient, listener.Config{
		ScaleSetID: scaleSet.ID,
		MaxRunners: listenerMax,
		Logger:     listenerLogger.WithGroup("listener"),
	})
	if err != nil {
		return fmt.Errorf("runner %s: create listener: %w", name, err)
	}

	// Create scaler
	scaler := outrunner.NewScaler(
		logger.WithGroup("scaler"),
		client, scaleSet.ID, maxRunners, name, runner, prov, group,
	)

	logger.Info("Listening for jobs", slog.Int("maxRunners", maxRunners))
	err = l.Run(ctx, scaler)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	scaler.Shutdown(shutdownCtx)

	if err != nil {
		if !errors.Is(err, context.Canceled) {
			returnErr = fmt.Errorf("runner %s: listener: %w", name, err)
		}
	}
	return returnErr
}

func createProvisioner(logger *slog.Logger, runner *outrunner.RunnerConfig) (outrunner.Provisioner, error) {
	switch runner.ProviderType() {
	case "docker":
		return docker.New(logger.WithGroup("docker"))
	case "libvirt":
		return libvirt.New(logger.WithGroup("libvirt"), libvirt.Config{
			Socket: runner.Libvirt.Socket,
		})
	case "tart":
		return tart.New(logger.WithGroup("tart")), nil
	default:
		return nil, fmt.Errorf("unknown provider type %q", runner.ProviderType())
	}
}

func getOrCreateScaleSet(ctx context.Context, logger *slog.Logger, client *scaleset.Client, runnerGroupID int, name string, labels []scaleset.Label) (*scaleset.RunnerScaleSet, error) {
	scaleSet, err := client.GetRunnerScaleSet(ctx, runnerGroupID, name)
	if err != nil {
		return nil, fmt.Errorf("get scale set: %w", err)
	}
	if scaleSet == nil {
		logger.Info("Creating scale set")
		scaleSet, err = client.CreateRunnerScaleSet(ctx, &scaleset.RunnerScaleSet{
			Name:          name,
			RunnerGroupID: runnerGroupID,
			Labels:        labels,
			RunnerSetting: scaleset.RunnerSetting{
				DisableUpdate: true,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("create scale set: %w", err)
		}
		return scaleSet, nil
	}
	if !labelsMatch(scaleSet.Labels, labels) {
		logger.Info("Updating scale set labels")
		scaleSet.Labels = labels
		scaleSet, err = client.UpdateRunnerScaleSet(ctx, scaleSet.ID, scaleSet)
		if err != nil {
			return nil, fmt.Errorf("update scale set labels: %w", err)
		}
	}
	return scaleSet, nil
}

// labelsMatch checks if the existing scale set labels match the desired labels.
func labelsMatch(existing []scaleset.Label, desired []scaleset.Label) bool {
	if len(existing) != len(desired) {
		return false
	}
	have := make(map[string]bool, len(existing))
	for _, l := range existing {
		have[l.Name] = true
	}
	for _, l := range desired {
		if !have[l.Name] {
			return false
		}
	}
	return true
}

// cleanupOrphans removes leftover resources from previous runs.
func cleanupOrphans(logger *slog.Logger, prov outrunner.Provisioner, name string) {
	prefix := name + "-"
	type cleaner interface {
		Cleanup(prefix string)
	}
	if c, ok := prov.(cleaner); ok {
		c.Cleanup(prefix)
	}
}
