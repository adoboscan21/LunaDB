package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/olekukonko/tablewriter"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

func (c *cli) negotiateHelloQuiet(database string) error {
	payload, err := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 2,
		ClientName:      "lunadb-cli",
		ClientVersion:   "3.0.0",
		Database:        database,
		Capabilities:    protocol.ServerCapabilitiesV2,
	})
	if err != nil {
		return err
	}
	st, msg, _, err := c.sendAndReadRaw(func(w io.Writer) error {
		return protocol.WriteHelloCommand(w, payload)
	})
	if err != nil {
		return err
	}
	if st != protocol.StatusOk {
		return fmt.Errorf("server rejected HELLO: %s", msg)
	}
	return nil
}

func (c *cli) authenticateTokenDirect(tok string) error {
	st, msg, _, err := c.sendAndReadRaw(func(w io.Writer) error {
		return protocol.WriteAuthTokenCommand(w, tok)
	})
	if err != nil {
		return err
	}
	if st != protocol.StatusOk {
		return errors.New(msg)
	}
	c.isAuthenticated = true
	c.currentUser = "token-session"
	c.invalidateCollectionCache()
	c.refreshAutocomplete()
	fmt.Println(colorOK("√ " + msg))
	return nil
}

func (c *cli) handleHello(_ string) error {
	payload, err := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 2,
		ClientName:      "lunadb-cli",
		ClientVersion:   "3.0.0",
		Capabilities:    protocol.ServerCapabilitiesV2,
	})
	if err != nil {
		return err
	}
	return c.sendAndRead("hello", func(w io.Writer) error {
		return protocol.WriteHelloCommand(w, payload)
	})
}

func (c *cli) handleLoginToken(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 || tokens[0] == "" {
		return errors.New("usage: login token <session_token>")
	}
	status, msg, _, err := c.sendAndReadRaw(func(w io.Writer) error {
		return protocol.WriteAuthTokenCommand(w, tokens[0])
	})
	if err != nil {
		return err
	}
	table := tablewriter.NewWriter(os.Stdout)
	table.Header([]string{"Status", "Message"})
	table.Append([]string{getStatusString(status), msg})
	table.Render()
	fmt.Println("---")
	if status == protocol.StatusOk {
		c.isAuthenticated = true
		c.currentUser = "token-session"
		c.invalidateCollectionCache()
		c.refreshAutocomplete()
	}
	return nil
}

func (c *cli) handleTokenIssue(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	var ttl uint32 = 300
	if len(tokens) == 1 {
		v, pErr := strconv.ParseUint(tokens[0], 10, 32)
		if pErr != nil {
			return fmt.Errorf("invalid ttl_seconds: %w", pErr)
		}
		ttl = uint32(v)
	} else if len(tokens) > 1 {
		return errors.New("usage: token issue [<ttl_seconds>]")
	}
	return c.sendAndRead("token issue", func(w io.Writer) error {
		return protocol.WriteTokenIssueCommand(w, ttl)
	})
}

func (c *cli) handleBeginEx(args string) error {
	if c.inTransaction {
		return errors.New("a transaction is already in progress")
	}
	var optsPayload []byte
	if strings.TrimSpace(args) != "" {
		var err error
		optsPayload, err = c.getJSONPayload(strings.TrimSpace(args))
		if err != nil {
			return err
		}
	}
	status, msg, _, err := c.sendAndReadRaw(func(w io.Writer) error {
		return protocol.WriteBeginExCommand(w, optsPayload)
	})
	if err != nil {
		return err
	}
	table := tablewriter.NewWriter(os.Stdout)
	table.Header([]string{"Status", "Message"})
	table.Append([]string{getStatusString(status), msg})
	table.Render()
	fmt.Println("---")
	if status == protocol.StatusOk {
		c.inTransaction = true
		c.refreshAutocomplete()
		fmt.Println(colorOK("√ Transaction started."))
	}
	return nil
}

func (c *cli) handleIndexCreateEx(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection index create ex <coll> <spec_json|path>")
	}
	specBSON, err := c.getJSONPayload(tokens[1])
	if err != nil {
		return err
	}
	return c.sendAndRead("collection index create ex", func(w io.Writer) error {
		return protocol.WriteIndexCreateExCommand(w, tokens[0], specBSON)
	})
}

func (c *cli) handleSchemaSet(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection schema set <coll> <schema_json|path|clear>")
	}
	var schemaBSON []byte
	if !strings.EqualFold(tokens[1], "clear") {
		schemaBSON, err = c.getJSONPayload(tokens[1])
		if err != nil {
			return err
		}
	}
	return c.sendAndRead("collection schema set", func(w io.Writer) error {
		return protocol.WriteCollectionSchemaSetCommand(w, tokens[0], schemaBSON)
	})
}

func (c *cli) handleSchemaGet(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: collection schema get <coll>")
	}
	return c.sendAndRead("collection schema get", func(w io.Writer) error {
		return protocol.WriteCollectionSchemaGetCommand(w, tokens[0])
	})
}

func (c *cli) handleAnalyze(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: collection analyze <coll>")
	}
	return c.sendAndRead("collection analyze", func(w io.Writer) error {
		return protocol.WriteAnalyzeCommand(w, tokens[0])
	})
}

func (c *cli) handleCompact(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	colName := ""
	if len(tokens) == 1 {
		colName = tokens[0]
	} else if len(tokens) > 1 {
		return errors.New("usage: collection compact [<coll>]")
	}
	return c.sendAndRead("collection compact", func(w io.Writer) error {
		return protocol.WriteCompactCommand(w, colName)
	})
}
