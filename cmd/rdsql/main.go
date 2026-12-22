package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rdsdata/types"

	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/peterh/liner"
	"github.com/raff/rdsql"
)

const (
	stdoutName = "<stdout>"

	// maximum statement size accepted by the database
	maxLineSize = 64 * 1024
)

var (
	resourceArn = os.Getenv("RDS_RESOURCE")
	secretArn   = os.Getenv("RDS_SECRET")
	dbName      = os.Getenv("RDS_DATABASE")
	profile     = os.Getenv("RDS_PROFILE")
	delimiter   = ""
	tformat     = "table"
	elapsed     bool
	debug       bool
	verbose     bool
	silent      bool
	output      = os.Stdout
	outputName  = stdoutName

	keywords = []string{
		"BEGIN",
		"START",
		"COMMIT",
		"ROLLBACK",
		"TRANSACTION",
		"END",
		"EXEC",
		"SELECT",
		"COUNT",
		"FROM",
		"WHERE",
		"IN",
		"IS",
		"NOT",
		"NULL",
		"AS",
		"AND",
		"OR",
		"LIKE",
		"INSERT",
		"IGNORE",
		"INTO",
		"VALUES",
		"UPDATE",
		"SET",
		"USE",
		"TABLE",
		"LIMIT",
		"ORDER BY",
		"ASC",
		"DESC",
		"CURRENT_TIMESTAMP",
		"DESCRIBE",
		"SHOW",
		"TABLES",
		"INDEX",
		"JOIN",
		"LEFT",
		"RIGHT",
		"OUTER",
		"INNER",
		"ON",
		"GROUP BY",
		"HAVING",
		"UNION",
		"ALL",
	}

	historyfile = ".rdsql"
)

func init() {
	sort.Strings(keywords)

	if profile == "" {
		profile = os.Getenv("AWS_PROFILE")
	}
}

func main() {
	os.Exit(run())
}

// run returns the process exit status. It's separate from main so that
// deferred calls are executed before exiting.
func run() (status int) {
	flag.StringVar(&resourceArn, "resource", resourceArn, "resource ARN")
	flag.StringVar(&secretArn, "secret", secretArn, "resource secret")
	flag.StringVar(&dbName, "database", dbName, "database")
	flag.StringVar(&profile, "profile", profile, "AWS profile")
	flag.StringVar(&delimiter, "delimiter", delimiter, "Statement delimiter")
	flag.StringVar(&tformat, "format", tformat, "output format (tabs, table, csv)")
	flag.BoolVar(&elapsed, "elapsed", elapsed, "print elapsed time")
	flag.BoolVar(&debug, "debug", debug, "enable debugging")
	flag.BoolVar(&verbose, "verbose", verbose, "log statements before execution")
	flag.BoolVar(&silent, "silent", silent, "print less output (no column names, no total records")
	flag.IntVar(&rdsql.PingRetries, "wait", 10, "how long to wait for initial ping")
	flag.IntVar(&rdsql.QueryRetries, "retries", rdsql.QueryRetries, "number of query retries")

	timeout := flag.Duration("timeout", 2*time.Minute, "request timeout")
	cont := flag.Bool("continue", true, "continue after timeout (for DDL statements)")
	trans := flag.Bool("transaction", false, "wrap full session in a remote transaction")
	fparams := flag.String("params", "", "query parameters (comma separated list of name=value pair)")

	flag.Parse()

	switch tformat {
	case "csv", "tabs", "Tabs", "table", "Table":
		// good

	default:
		log.Fatalf("Invalid output format: %v", tformat)
	}

	awscfg := rdsql.GetAWSConfig(profile, debug)
	client := rdsql.ClientWithOptions(awscfg, resourceArn, secretArn, dbName)
	client.Continue = *cont
	client.Timeout = *timeout

	if len(delimiter) > 0 {
		delimiter = delimiter[0:1]
	}
	if delimiter == "[" {
		delimiter = ""
	}

	params := parseParams(*fparams)

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	defer signal.Stop(c)

	if err := client.Ping(c); err != nil {
		log.Fatalf("Cannot connect to database: %v", err)
	}

	var transactionId string
	var dberr error
	var res rdsql.Results

	if *trans {
		shouldPrint := printElapsed("BEGIN TRANSACTION:", elapsed)
		tid, err := client.BeginTransaction(c)
		shouldPrint()

		if err != nil {
			log.Println("BEGIN TRANSACTION:", err)
			return 1
		}

		fmt.Println("BEGIN TRANSACTION:", tid)
		transactionId = tid

		defer func() {
			shouldPrint := printElapsed("END TRANSACTION:", elapsed)

			if res, err := client.EndTransaction(transactionId, dberr == nil, c); err != nil {
				log.Println("END TRANSACTION:", err)
				status = 1
			} else {
				log.Println("END TRANSACTION:", res)
			}

			shouldPrint()
		}()
	}

	if flag.NArg() != 0 {
		stmt := strings.Join(flag.Args(), " ")

		shouldPrint := printElapsed("EXEC:", elapsed)
		res, dberr = client.ExecuteStatement(stmt, rdsql.ParamMap(params), transactionId, c)
		shouldPrint()

		if dberr != nil {
			log.Println(dberr)
			log.Println("STMT:", stmt)
			return 1
		}

		printResults(res, tformat)
		return
	}

	var readLine func(prompt string) (string, error)
	var line *liner.State

	_, terr := liner.TerminalMode()
	inputRedirected := terr != nil

	if inputRedirected {
		// liner splits redirected input lines longer than 4096 bytes,
		// so read it directly
		readLine = lineReader(os.Stdin, maxLineSize)
	} else {
		line = liner.NewLiner()
		defer line.Close()

		readLine = line.Prompt

		if f, err := os.Open(historyfile); err == nil {
			line.ReadHistory(f)
			f.Close()
		}

		defer func() {
			if f, err := os.Create(historyfile); err == nil {
				line.WriteHistory(f)
				f.Close()
			}
		}()

		line.SetWordCompleter(func(line string, pos int) (head string, completions []string, tail string) {
			head = line[:pos]
			tail = line[pos:]

			i := strings.LastIndex(head, " ")
			w := head[i+1:]

			head = strings.TrimSuffix(head, w)
			w = strings.ToUpper(w)

			for _, n := range keywords {
				if strings.HasPrefix(n, w) {
					completions = append(completions, n)
				}
			}
			return
		})
	}

	var stmt string
	var multi bool

	prompt := map[bool]string{
		false: "> ",
		true:  ": ",
	}

	for {
		l, err := readLine(prompt[multi])
		if err != nil {
			if err == io.EOF {
				fmt.Println()
				return
			}
			dberr = err // don't commit a partially executed transaction
			log.Println(err)
			return 1
		}

		if strings.HasPrefix(strings.TrimSpace(l), "--") { // comment
			continue
		}

		if delimiter == "" {
			if multi == false {
				if l == "[[[" {
					multi = true
					stmt = ""
					continue
				} else {
					stmt = l
				}
			} else {
				if l == "]]]" {
					multi = false
				} else {
					stmt += "\n" + strings.TrimSpace(l)
					continue
				}
			}
		} else {
			l = strings.TrimSpace(l)
			if l == "" {
				continue
			} else if strings.HasPrefix(l, `\`) {
				// commands are never multi-line and don't affect a pending statement
				if !inputRedirected {
					addHistory(line, l)
				}
				if !executeCommand(client, l) && inputRedirected {
					// for scripts, break at first error
					return 1
				}
				continue
			} else if multi == false {
				stmt = strings.TrimSuffix(l, delimiter)

				if !strings.HasSuffix(l, delimiter) {
					multi = true
					continue
				}
			} else {
				stmt += "\n" + strings.TrimSuffix(l, delimiter)

				if strings.HasSuffix(l, delimiter) {
					multi = false
				} else {
					continue
				}
			}
		}

		stmt = strings.TrimSpace(stmt)
		if len(l) == 0 {
			continue
		}

		if !inputRedirected {
			addHistory(line, stmt)
		}

		if strings.HasPrefix(stmt, `\`) {
			if !executeCommand(client, stmt) && inputRedirected {
				// for scripts, break at first error
				return 1
			}
			continue
		}

		if verbose {
			fmt.Println("--", stmt)
		}

		shouldPrint := printElapsed("EXEC:", elapsed)
		res, dberr = client.ExecuteStatement(stmt, rdsql.ParamMap(params), transactionId, c)
		shouldPrint()

		if dberr != nil {
			log.Println(dberr)
			log.Printf("STMT: %q\n", stmt)

			if inputRedirected { // for scripts, break at first error
				return 1
			}
		} else {
			printResults(res, tformat)
		}
	}
}

// addHistory adds a statement to the history, which is line based.
// Multi-line statements with comments are skipped, since joining their lines
// would comment out part of the statement when recalled.
func addHistory(line *liner.State, stmt string) {
	if strings.Contains(stmt, "\n") {
		if strings.Contains(stmt, "--") || strings.Contains(stmt, "#") {
			return
		}

		stmt = strings.ReplaceAll(stmt, "\n", " ")
	}

	line.AppendHistory(stmt)
}

// lineReader returns a function that reads lines of up to maxSize bytes from r.
// The prompt is ignored.
func lineReader(r io.Reader, maxSize int) func(string) (string, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, maxSize+len("\r\n"))

	return func(string) (string, error) {
		if scanner.Scan() {
			return scanner.Text(), nil
		}

		if err := scanner.Err(); err != nil {
			return "", fmt.Errorf("reading input (max line size %v): %w", maxSize, err)
		}

		return "", io.EOF
	}
}

func printElapsed(prefix string, print bool) func() {
	if !print {
		return func() {}
	}

	t := time.Now()

	return func() {
		fmt.Println(prefix, "Elapsed:", time.Since(t).Truncate(time.Millisecond))
	}
}

func printResults(res rdsql.Results, tformat string) {
	if debug {
		if dmesg, err := json.MarshalIndent(res, "", " "); err == nil {
			log.Println("RESULT")
			log.Println(string(dmesg))
		}
	}

	defer func() {
		if !silent {
			nr := res.NumberOfRecordsUpdated
			if nr > 0 {
				fmt.Println("Updated", nr, "records")
			} else {
				fmt.Println("\nTotal", len(res.Records))
			}
		}
	}()

	cols := res.ColumnMetadata
	if len(cols) == 0 {
		return
	}

	t := table.NewWriter()

	if strings.ToLower(tformat) == "tabs" {
		t.SetStyle(table.Style{
			Name: "minimalSyle",
			Box: table.BoxStyle{
				MiddleVertical: " ",
			},
			Options: table.Options{
				SeparateColumns: true,
			},
		})
	}

	if tformat == "csv" || tformat[0] == 'T' || !silent {
		tr := make(table.Row, len(cols))
		for i := 0; i < len(cols); i++ {
			tr[i] = aws.ToString(cols[i].Label)
		}

		t.AppendHeader(tr)
	}

	for _, row := range res.Records {
		tr := make(table.Row, len(cols))

		for i, r := range row {
			tr[i] = format(r)
		}

		t.AppendRow(tr)
	}

	if tformat == "csv" {
		fmt.Fprintln(output, t.RenderCSV())
	} else {
		fmt.Fprintln(output, t.Render())
	}
}

func format(f rdsql.Field) string {
	// type switches can be used to check the union value
	switch v := f.(type) {
	case *types.FieldMemberArrayValue:
		return fmt.Sprintf("unsupported array value: %v", v.Value) // Value is types.ArrayValue

	case *types.FieldMemberBlobValue:
		return string(v.Value) // Value is []byte

	case *types.FieldMemberBooleanValue:
		return strconv.FormatBool(v.Value) // Value is bool

	case *types.FieldMemberDoubleValue:
		return strconv.FormatFloat(v.Value, 'f', -1, 64) // Value is float64

	case *types.FieldMemberIsNull:
		return "NULL"

	case *types.FieldMemberLongValue:
		return strconv.FormatInt(v.Value, 10) // Value is int64

	case *types.FieldMemberStringValue:
		return v.Value // Value is string

	case *types.UnknownUnionMember:
		return fmt.Sprintf("unknown tag: %v", v.Tag)

	default:
		return fmt.Sprintf("union is nil or unknown type: %#v", f)
	}

	return ""
}

func parseParams(s string) map[string]interface{} {
	if len(s) == 0 {
		return nil
	}

	parts := strings.Split(s, ",")
	params := make(map[string]interface{})

	for _, p := range parts {
		nv := strings.SplitN(p, "=", 2)
		if len(nv) != 2 {
			log.Fatal("invalid name=value pair")
		}

		if len(nv[1]) == 0 {
			params[nv[0]] = nil
		} else {
			params[nv[0]] = nv[1]
		}
	}

	return params
}

const help = `
Available commands are:

?         (\?) Synonym for 'help'
continue  (\c) Continue/stop after timeout
debug     (\D) Enable/disable debug mode
delimiter (\d) Set statement delimiter
echo      (\E) Echo text
elapsed   (\e) Enable/disable elapsed time
format    (\f) Set output format (tabs, table, csv)
help      (\h) Display this help
output    (\o) output to file
sleep     (\s) sleep for specified duration
timeout   (\t) Set request timeout
use       (\u) Use specified database
verbose   (\v) Enable/disable verbose mode
`

// parseBool is strconv.ParseBool that also accepts yes/no, y/n and on/off.
func parseBool(s string) (bool, error) {
	switch strings.ToLower(s) {
	case "yes", "y", "on":
		return true, nil
	case "no", "n", "off":
		return false, nil
	}

	return strconv.ParseBool(s)
}

// parseDuration is time.ParseDuration where a number without unit is in seconds.
func parseDuration(s string) (time.Duration, error) {
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		s += "s"
	}

	return time.ParseDuration(s)
}

func executeCommand(client *rdsql.Client, cmd string) bool {
	var c string
	params := strings.Fields(cmd)
	c, params = params[0], params[1:]

	switch {
	case c == `\?` || strings.HasPrefix(c, `\h`): // help
		fmt.Print(help)

	case strings.HasPrefix(c, `\D`) || strings.HasPrefix(c, `\debug`): // debug [bool]
		if len(params) > 0 {
			b, err := parseBool(params[0])
			if err != nil {
				fmt.Println("Not boolean:", params[0])
				return false
			}
			debug = b
		}
		fmt.Println("debug", debug)

	case strings.HasPrefix(c, `\d`): // delimiter [char]
		if len(params) > 0 {
			d := params[0]
			if d[0] == '[' {
				delimiter = ""
			} else {
				delimiter = d[0:1]
			}
			if silent {
				return true
			}
		}
		fmt.Println("delimiter", delimiter)

	case strings.HasPrefix(c, `\E`) || strings.HasPrefix(c, `\echo`): // echo [text]
		text := strings.TrimPrefix(cmd, c)
		if len(text) > 0 {
			text = text[1:] // skip the separator
		}
		fmt.Println(text)

	case strings.HasPrefix(c, `\e`): // elapsed [bool]
		if len(params) > 0 {
			b, err := parseBool(params[0])
			if err != nil {
				fmt.Println("Not boolean:", params[0])
				return false
			}
			elapsed = b
			if silent {
				return true
			}
		}
		fmt.Println("elapsed", elapsed)

	case strings.HasPrefix(c, `\c`): // continue [bool]
		if len(params) > 0 {
			if cont, err := parseBool(params[0]); err != nil {
				fmt.Println("Not boolean:", params[0])
				return false
			} else {
				client.Continue = cont
			}
			if silent {
				return true
			}
		}
		fmt.Println("continue", client.Continue)

	case strings.HasPrefix(c, `\t`): // timeout [duration]
		if len(params) > 0 {
			if t, err := parseDuration(params[0]); err != nil {
				fmt.Println("Invalid duration", params[0])
				return false
			} else {
				client.Timeout = t
			}
			if silent {
				return true
			}
		}
		fmt.Println("timeout", client.Timeout)

	case strings.HasPrefix(c, `\u`): // use [database name]
		if len(params) > 0 {
			if u, err := strconv.Unquote(params[0]); err == nil {
				params[0] = u
			}
			client.Database = params[0]
			if silent {
				return true
			}
		}
		fmt.Println("use", client.Database)

	case strings.HasPrefix(c, `\v`): // verbose [bool]
		if len(params) > 0 {
			b, err := parseBool(params[0])
			if err != nil {
				fmt.Println("Not boolean:", params[0])
				return false
			}
			verbose = b
		}
		fmt.Println("verbose", verbose)

	case strings.HasPrefix(c, `\f`): // format [output format]
		if len(params) > 0 {
			switch params[0] {
			case "csv", "tabs", "Tabs", "table", "Table":
				tformat = params[0]

			default:
				fmt.Printf("Invalid output format: %v\n", params[0])
				return false
			}
			if silent {
				return true
			}
		}
		fmt.Println("format", tformat)

	case strings.HasPrefix(c, `\o`): // output [file|-]
		if len(params) > 0 {
			if params[0] == "-" {
				if output != os.Stdout {
					output.Sync()
					output.Close()
				}

				output = os.Stdout
				outputName = stdoutName
			} else if f, err := os.Create(params[0]); err != nil {
				fmt.Println(err)
				return false
			} else {
				if output != os.Stdout {
					output.Sync()
					output.Close()
				}

				output = f
				outputName = params[0]
			}
		}

		fmt.Println("output", outputName)

	case strings.HasPrefix(c, `\s`): // sleep [duration]
		if len(params) > 0 {
			stime, err := parseDuration(params[0])
			if err != nil {
				fmt.Println("invalid duration", params[0])
				return false
			}
			if !silent {
				fmt.Println("sleep", stime)
			}
			time.Sleep(stime)
		}

	default:
		fmt.Println("unknown command", c)
		fmt.Print(help)
		return false
	}

	return true
}
