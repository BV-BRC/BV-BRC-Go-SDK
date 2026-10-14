// Command p3-all-subsystem-roles retrieves all subsystems and their roles from the BV-BRC database.
//
// This command queries the BV-BRC subsystem database and returns subsystem/role pair records
// matching the specified criteria. It supports standard data query options
// for filtering and field selection.
//
// Usage:
//
//	p3-all-subsystem-roles [options]
//
// Examples:
//
//	# Get all subsystems with a specific class
//	p3-all-subsystem-roles --eq subsystem_class,Metabolism
//
//	# Get subsystems with selected fields
//	p3-all-subsystem-roles -a subsystem_id -a subsystem_name -a role_name
//
//	# Count subsystems matching criteria
//	p3-all-subsystem-roles --eq superclass,Metabolism --count
//
//	# Limit results
//	p3-all-subsystem-roles --limit 100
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
	Use:   "p3-all-subsystem-roles",
	Short: "Return all subsystems and their roles from BV-BRC",
	Long: `This script returns the IDs of all the subsystems in the BV-BRC database and their roles.
There will be one output line per subsystem/role pair. It supports standard filtering
parameters to filter the output and column options to select the columns to return.

    p3-all-subsystem-roles [options]

The output columns are defined by the --attr (-a) option. If no columns
are specified, a default set of columns is returned including subsystem_id,
subsystem_name, and role_name.

Examples:

  # Get all subsystems with a specific class
  p3-all-subsystem-roles --eq subsystem_class,Metabolism

  # Get subsystems with selected fields
  p3-all-subsystem-roles -a subsystem_id -a subsystem_name -a role_name

  # Count subsystems matching criteria
  p3-all-subsystem-roles --eq superclass,Metabolism --count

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
		fields, err := client.GetSchema(ctx, "subsystem")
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

	// ID column for the subsystem object. p3-all-* are id-centric (Perl select_clause
	// idFlag=1): the ID is always selected and emitted as the first column.
	idColumn := api.GetIDColumn("subsystem")

	// Build query from options
	query, err := dataOpts.BuildQueryWithFields(dataOpts.SelectIDCentricFields(idColumn))
	if err != nil {
		return fmt.Errorf("building query: %w", err)
	}

	// Handle count mode
	if dataOpts.Count {
		count, err := client.Count(ctx, "subsystem", query)
		if err != nil {
			return fmt.Errorf("counting subsystems: %w", err)
		}
		fmt.Println(count)
		return nil
	}

	// Output columns: ID column first, then any --attr columns.
	fields := dataOpts.SelectIDCentricFields(idColumn)

	// Open the output. With --resume this picks up from the sidecar checkpoint,
	// rolling back any page that was written but never committed.
	dump, err := cli.OpenDump(ioOpts.Output, resumeOpts,
		cli.DumpSignature(client.BaseURL, "subsystem", query, fields))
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
	err = client.QueryCallback(ctx, "subsystem", query, func(records []map[string]any, info *api.ChunkInfo) bool {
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
		return fmt.Errorf("querying subsystems: %w", err)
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
