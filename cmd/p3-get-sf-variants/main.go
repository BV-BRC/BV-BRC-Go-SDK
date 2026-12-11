// Command p3-get-sf-variants retrieves variant data for sequence features from BV-BRC.
//
// This command reads sequence feature IDs from the standard input and retrieves the
// corresponding sequence feature variant (sfvt) records from the BV-BRC database.
//
// Usage:
//
//	p3-get-sf-variants [options] < sf_ids.txt
//
// Examples:
//
//	# Get variants for sequence feature IDs in a file
//	p3-get-sf-variants < sf_ids.txt
//
//	# Get specific fields
//	p3-get-sf-variants -a sfvt_id -a sfvt_sequence -a sfvt_genome_count < sf_ids.txt
//
//	# Use a specific column from input
//	p3-get-sf-variants --col 2 < input.txt
package main

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/api"
	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/auth"
	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/internal/cli"
	_ "github.com/BV-BRC/BV-BRC-Go-SDK/v2/internal/cliproduct"
	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/internal/cliroot"
	"github.com/spf13/cobra"
)

var (
	dataOpts cli.DataOptions
	colOpts  cli.ColOptions
	ioOpts   cli.IOOptions
)

var rootCmd = &cobra.Command{
	Use:   "p3-get-sf-variants",
	Short: "Return variant data for sequence feature IDs from stdin",
	Long: `This script reads sequence feature IDs from the standard input and returns
the corresponding sequence feature variant (sfvt) records from the BV-BRC database.

The input should be tab-delimited with sequence feature IDs in the specified column
(default: last column). The output includes the original input columns plus the
requested sfvt data fields.

Examples:

  # Get variants for sequence feature IDs in a file
  p3-get-sf-variants < sf_ids.txt

  # Get specific fields
  p3-get-sf-variants -a sfvt_id -a sfvt_sequence -a sfvt_genome_count < sf_ids.txt

  # Use a specific column from input
  p3-get-sf-variants --col 2 < input.txt`,
	RunE:         run,
	SilenceUsage: true, // Don't print usage on runtime errors
}

func init() {
	cli.AddDataFlags(rootCmd, &dataOpts)
	cli.AddColFlags(rootCmd, &colOpts, 100)
	cli.AddIOFlags(rootCmd, &ioOpts)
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
	if dataOpts.Verbose {
		clientOpts = append(clientOpts, api.WithVerbose(true))
	}
	if dataOpts.UserAgent != "" {
		clientOpts = append(clientOpts, api.WithUserAgent(dataOpts.UserAgent))
	}
	client := api.NewClient(clientOpts...)

	// Handle --fields option
	if dataOpts.Fields {
		fields, err := client.GetSchema(ctx, "sfvt")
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

	// Open input
	inFile, err := cli.OpenInput(ioOpts.Input)
	if err != nil {
		return fmt.Errorf("opening input: %w", err)
	}
	defer inFile.Close()

	// Open output
	outFile, err := cli.OpenOutput(ioOpts.Output)
	if err != nil {
		return fmt.Errorf("opening output: %w", err)
	}
	defer outFile.Close()

	// Create tab reader/writer
	reader := cli.NewTabReader(inFile, !colOpts.NoHead)
	writer := cli.NewTabWriter(outFile)
	defer writer.Flush()

	// Read headers and find key column
	inputHeaders, err := reader.Headers()
	if err != nil {
		return fmt.Errorf("reading headers: %w", err)
	}

	keyCol, err := reader.FindColumn(colOpts.Col)
	if err != nil {
		return fmt.Errorf("finding key column: %w", err)
	}

	// Get default fields for sfvt object
	defaultFields := api.GetDefaultFields("sfvt")
	fields := dataOpts.GetSelectFields(defaultFields)

	// Ensure sf_id is in the select list for result association
	hasSFID := false
	for _, f := range fields {
		if f == "sf_id" {
			hasSFID = true
			break
		}
	}
	selectFields := fields
	if !hasSFID {
		selectFields = append([]string{"sf_id"}, fields...)
	}

	// Write output headers
	var outputHeaders []string
	if dataOpts.Count {
		outputHeaders = cli.CountHeaders(inputHeaders, "", "sfvt")
	} else {
		if inputHeaders != nil {
			outputHeaders = append(outputHeaders, inputHeaders...)
		}
		for _, f := range fields {
			outputHeaders = append(outputHeaders, "sfvt."+f)
		}
	}
	if err := writer.WriteHeaders(outputHeaders); err != nil {
		return fmt.Errorf("writing headers: %w", err)
	}

	// Get delimiter for multi-valued fields
	delim := ioOpts.GetDelimiter()

	// Process in batches
	for {
		keys, rows, err := reader.ReadBatch(colOpts.BatchSize, keyCol)
		if err != nil && err != io.EOF {
			return fmt.Errorf("reading batch: %w", err)
		}
		if len(keys) == 0 {
			break
		}

		// Build a map of sf_id -> input rows for result association
		// Multiple sfvt records may match a single sf_id
		rowMap := make(map[string][]string)
		for i, key := range keys {
			rowMap[key] = rows[i]
		}

		// --count: a key can match many records here, so the batched
		// result cannot be reduced to a per-key tally without pulling
		// back every record. Ask the API for each key's total instead --
		// one small request per key rather than one request that drags
		// everything over the wire. This also produces the count-0 rows
		// for keys the batch path drops entirely.
		if dataOpts.Count {
			for i, key := range keys {
				cq, err := dataOpts.BuildQueryWithFields(selectFields)
				if err != nil {
					return fmt.Errorf("building query: %w", err)
				}
				cq.Eq("sf_id", key)
				n, err := client.Count(ctx, "sfvt", cq)
				if err != nil {
					return fmt.Errorf("counting sfvt records for %s: %w", key, err)
				}
				if err := cli.WriteCountRow(writer, rows[i], n); err != nil {
					return fmt.Errorf("writing count row: %w", err)
				}
			}
			continue
		}

		// Query sfvt records filtered by sf_id for this batch
		query, err := dataOpts.BuildQueryWithFields(selectFields)
		if err != nil {
			return fmt.Errorf("building query: %w", err)
		}
		query.In("sf_id", keys...)

		results, err := client.Query(ctx, "sfvt", query)
		if err != nil {
			return fmt.Errorf("querying sfvt records: %w", err)
		}

		// Output results joined back to input rows
		for _, result := range results {
			sfID, _ := result["sf_id"].(string)
			inputRow := rowMap[sfID]

			var outRow []string
			outRow = append(outRow, inputRow...)
			for _, f := range fields {
				outRow = append(outRow, cli.FormatValue(result[f], delim))
			}

			if err := writer.WriteRow(outRow...); err != nil {
				return fmt.Errorf("writing row: %w", err)
			}
		}

	}

	return nil
}

func main() {
	if err := cliroot.Execute(rootCmd); err != nil {
		os.Exit(1)
	}
}
