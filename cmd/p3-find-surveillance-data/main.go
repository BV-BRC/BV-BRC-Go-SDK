// Command p3-find-surveillance-data searches for surveillance data in the BV-BRC database.
//
// This command queries the BV-BRC surveillance database and returns records
// matching the specified criteria. At least one filtering parameter must be
// specified.
//
// Usage:
//
//	p3-find-surveillance-data [options]
//
// Examples:
//
//	# Find surveillance data for a specific country
//	p3-find-surveillance-data --eq collection_country,USA
//
//	# Find surveillance data with a specific pathogen test result
//	p3-find-surveillance-data --eq pathogen_test_result,Positive
//
//	# List available fields
//	p3-find-surveillance-data --fields
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/api"
	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/auth"
	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/internal/cli"
	_ "github.com/BV-BRC/BV-BRC-Go-SDK/v2/internal/cliproduct"
	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/internal/cliroot"
	"github.com/spf13/cobra"
)

var (
	dataOpts   cli.DataOptions
	ioOpts     cli.IOOptions
	resumeOpts cli.ResumeOptions
)

var rootCmd = &cobra.Command{
	Use:   "p3-find-surveillance-data",
	Short: "Return surveillance data from BV-BRC",
	Long: `This script returns surveillance data from the BV-BRC database.
It supports standard filtering parameters to filter the output and column
options to select the columns to return. At least one filtering parameter
must be specified.

    p3-find-surveillance-data [options]

The output columns are defined by the --attr (-a) option. If no columns
are specified, a default set of columns is returned.

Examples:

  # Find surveillance data for a specific country
  p3-find-surveillance-data --eq collection_country,USA

  # Find surveillance data with a specific pathogen test result
  p3-find-surveillance-data --eq pathogen_test_result,Positive -a sample_identifier -a host_species

  # List available fields
  p3-find-surveillance-data --fields

Resumable dumps:

  --resume checkpoints progress to <output>.state, so an interrupted dump
  continues where it stopped rather than starting over. It requires -o FILE,
  because a pipe cannot be rolled back to a checkpoint. Re-running a completed
  dump does nothing, and --limit counts rows in total rather than per attempt.

  A resumed dump is not a point-in-time snapshot: the cursor guarantees you
  never re-see a row you have passed, but records indexed between the
  interruption and the resume appear if they sort after the position reached.`,
	RunE:         run,
	SilenceUsage: true, // Don't print usage on runtime errors
}

func init() {
	cli.AddDataFlags(rootCmd, &dataOpts)
	cli.AddIOFlags(rootCmd, &ioOpts)
	cli.AddResumeFlags(rootCmd, &resumeOpts)
}

// hasFilters returns true if the user has specified at least one filtering parameter.
func hasFilters(opts *cli.DataOptions) bool {
	return len(opts.Equal) > 0 ||
		len(opts.Lt) > 0 ||
		len(opts.Le) > 0 ||
		len(opts.Gt) > 0 ||
		len(opts.Ge) > 0 ||
		len(opts.Ne) > 0 ||
		len(opts.In) > 0 ||
		len(opts.Required) > 0 ||
		opts.Keyword != ""
}

func run(cmd *cobra.Command, args []string) error {
	ctx := context.Background()

	// Get optional authentication token
	token, _ := auth.GetToken()

	// Create API client
	clientOpts := []api.ClientOption{}
	if token != nil {
		clientOpts = append(clientOpts, api.WithToken(token))
	}
	if dataOpts.Debug {
		clientOpts = append(clientOpts, api.WithDebug(true))
	}
	if dataOpts.APIURL != "" {
		clientOpts = append(clientOpts, api.WithBaseURL(dataOpts.APIURL))
	}
	if dataOpts.MaxRetries > 0 {
		clientOpts = append(clientOpts, api.WithMaxRetries(dataOpts.MaxRetries))
	}
	if dataOpts.Timeout > 0 {
		clientOpts = append(clientOpts, api.WithTimeout(dataOpts.Timeout))
	}
	if dataOpts.Verbose {
		clientOpts = append(clientOpts, api.WithVerbose(true))
	}
	if dataOpts.UserAgent != "" {
		clientOpts = append(clientOpts, api.WithUserAgent(dataOpts.UserAgent))
	}
	client := api.NewClient(clientOpts...)

	// Handle --fields option
	if dataOpts.Fields {
		fields, err := client.GetSchema(ctx, "surveillance")
		if err != nil {
			return fmt.Errorf("getting schema: %w", err)
		}
		for _, f := range fields {
			if f.MultiValued {
				fmt.Printf("%s (multi)\n", f.Name)
			} else {
				fmt.Println(f.Name)
			}
		}
		return nil
	}

	// Require at least one filtering parameter (mirrors the Perl behavior)
	if !hasFilters(&dataOpts) {
		return fmt.Errorf("at least one filtering parameter is required")
	}

	// Get default fields for surveillance object
	defaultFields := api.GetDefaultFields("surveillance")

	// Build query from options
	query, err := dataOpts.BuildQuery(defaultFields)
	if err != nil {
		return fmt.Errorf("building query: %w", err)
	}

	// Handle count mode
	if dataOpts.Count {
		count, err := client.Count(ctx, "surveillance", query)
		if err != nil {
			return fmt.Errorf("counting surveillance records: %w", err)
		}
		fmt.Println(count)
		return nil
	}

	// Get the fields we're selecting
	fields := dataOpts.GetSelectFields(defaultFields)

	// Open the output. With --resume this picks up from the sidecar checkpoint,
	// rolling back any page that was written but never committed.
	dump, err := cli.OpenDump(ioOpts.Output, resumeOpts,
		cli.DumpSignature(client.BaseURL, "surveillance", query, fields))
	if err != nil {
		return err
	}
	defer dump.Close()

	// Resume where the last run stopped, charging rows already written against
	// --limit. Both are no-ops on a fresh run.
	dump.ApplyTo(query)
	if dump.Complete() {
		return nil
	}

	// The header row is already in the file when resuming.
	if !dump.Resumed() {
		if err := dump.Writer().WriteHeaders(fields); err != nil {
			return fmt.Errorf("writing headers: %w", err)
		}
	}

	// Get delimiter for multi-valued fields
	delim := ioOpts.GetDelimiter()

	// Page by cursor, writing each record as it arrives and checkpointing once
	// the page is on disk. A callback cannot return an error, so stash it.
	var pageErr error
	err = client.QueryCallback(ctx, "surveillance", query, func(records []map[string]any, info *api.ChunkInfo) bool {
		for _, record := range records {
			row := cli.FormatRecord(record, fields, delim)
			if err := dump.Writer().WriteRow(row...); err != nil {
				pageErr = fmt.Errorf("writing row: %w", err)
				return false
			}
		}
		if err := dump.CommitPage(info, len(records)); err != nil {
			pageErr = err
			return false
		}
		return true // continue fetching
	})
	if err != nil {
		return fmt.Errorf("querying surveillance data: %w", err)
	}
	if pageErr != nil {
		return pageErr
	}

	return dump.Finish()
}

func main() {
	if err := cliroot.Execute(rootCmd); err != nil {
		os.Exit(1)
	}
}
