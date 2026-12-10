package main

import (
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"lunadb/internal/protocol"
	"os"
	"sort"
	"strings"

	"github.com/olekukonko/tablewriter"
)

// getCommands defines all available commands, their help, handler, and category.
func (c *cli) getCommands() map[string]command {
	return map[string]command{
		// Authentication
		"hello":       {help: "hello - Negotiate Protocol v2 and show server version, role & capabilities", handler: (*cli).handleHello, category: "Authentication"},
		"login":       {help: "login <username> [<password>] - Authenticate to the server", handler: (*cli).handleLogin, category: "Authentication"},
		"login token": {help: "login token <token> - Fast-Auth using an HMAC-SHA256 session token", handler: (*cli).handleLoginToken, category: "Authentication"},
		"token issue": {help: "token issue [<ttl_seconds>] - Issue a signed session token for the current user", handler: (*cli).handleTokenIssue, category: "Authentication"},
		"help":        {help: "help - Shows this help message", handler: (*cli).handleHelp, category: "Authentication"},
		"exit":        {help: "exit - Exits the client", handler: (*cli).handleExit, category: "Authentication"},
		"clear":       {help: "clear - Clears the screen", handler: (*cli).handleClear, category: "Authentication"},

		// User Management
		"user create":     {help: "user create <user> <pass> <perms_json|path> - Create a new user", handler: (*cli).handleUserCreate, category: "User Management"},
		"user update":     {help: "user update <user> <perms_json|path> - Update a user's permissions", handler: (*cli).handleUserUpdate, category: "User Management"},
		"user delete":     {help: "user delete <username> - Delete a user", handler: (*cli).handleUserDelete, category: "User Management"},
		"update password": {help: "update password <user> [<new_pass>] - Change a user's password", handler: (*cli).handleChangePassword, category: "User Management"},

		// Transactions
		"begin":    {help: "begin - Starts a new MVCC Snapshot Isolation transaction", handler: (*cli).handleBegin, category: "Transactions"},
		"begin ex": {help: "begin ex <opts_json> - Starts a transaction with options (read_only, timeout_ms, max_write_bytes)", handler: (*cli).handleBeginEx, category: "Transactions"},
		"commit":   {help: "commit - Commits the current transaction", handler: (*cli).handleCommit, category: "Transactions"},
		"rollback": {help: "rollback - Rolls back the current transaction", handler: (*cli).handleRollback, category: "Transactions"},

		// Server Operations (Root only)
		"backup":  {help: "backup - Triggers a manual server backup (root only)", handler: (*cli).handleBackup, category: "Server Operations"},
		"restore": {help: "restore <backup_name> - Restores from a backup (root only)", handler: (*cli).handleRestore, category: "Server Operations"},

		// Collection Management
		"collection create": {help: "collection create <name> - Creates a new collection", handler: (*cli).handleCollectionCreate, category: "Collection Management"},
		"collection delete": {help: "collection delete <name> - Deletes a collection", handler: (*cli).handleCollectionDelete, category: "Collection Management"},
		"collection list":   {help: "collection list - Lists all available collections", handler: (*cli).handleCollectionList, category: "Collection Management"},

		// Index & Schema Management
		"collection index create":    {help: "collection index create <coll> <field> - Creates a single-field index", handler: (*cli).handleIndexCreate, category: "Index Management"},
		"collection index create ex": {help: "collection index create ex <coll> <spec_json|path> - Creates an advanced v2 index (UNIQUE, composite, covering, partial, multikey, TTL)", handler: (*cli).handleIndexCreateEx, category: "Index Management"},
		"collection index delete":    {help: "collection index delete <coll> <field|name> - Deletes an index", handler: (*cli).handleIndexDelete, category: "Index Management"},
		"collection index list":      {help: "collection index list <coll> - Lists indexes on a collection", handler: (*cli).handleIndexList, category: "Index Management"},
		"collection schema set":      {help: "collection schema set <coll> <schema_json|path|clear> - Sets or clears BSON schema validation", handler: (*cli).handleSchemaSet, category: "Collection Management"},
		"collection schema get":      {help: "collection schema get <coll> - Shows collection BSON schema validation", handler: (*cli).handleSchemaGet, category: "Collection Management"},
		"collection analyze":         {help: "collection analyze <coll> - Computes and persists optimizer statistics (_stats)", handler: (*cli).handleAnalyze, category: "Collection Management"},
		"collection compact":         {help: "collection compact [<coll>] - Triggers Pebble LSM compaction (root only)", handler: (*cli).handleCompact, category: "Server Operations"},

		// Item Operations
		"collection item set":         {help: "collection item set <coll> [<key>] <value_json|path> - Sets an item", handler: (*cli).handleItemSet, category: "Item Operations"},
		"collection item get":         {help: "collection item get <coll> <key> - Gets an item from a collection", handler: (*cli).handleItemGet, category: "Item Operations"},
		"collection item delete":      {help: "collection item delete <coll> <key> - Deletes an item from a collection", handler: (*cli).handleItemDelete, category: "Item Operations"},
		"collection item update":      {help: "collection item update <coll> <key> <patch_json|path> - Updates an item", handler: (*cli).handleItemUpdate, category: "Item Operations"},
		"collection item list":        {help: "collection item list <coll> - Lists all items in a collection (root only)", handler: (*cli).handleItemList, category: "Item Operations"},
		"collection item set many":    {help: "collection item set many <coll> <json_array|path> - Sets multiple items", handler: (*cli).handleItemSetMany, category: "Item Operations"},
		"collection item update many": {help: "collection item update many <coll> <patch_json_array|path> - Updates multiple items", handler: (*cli).handleItemUpdateMany, category: "Item Operations"},
		"collection item delete many": {help: "collection item delete many <coll> <keys_json_array|path> - Deletes multiple items", handler: (*cli).handleItemDeleteMany, category: "Item Operations"},

		// Query
		"collection query": {help: "collection query <coll> <query_json|path> - Performs a complex query", handler: (*cli).handleQuery, category: "Query"},

		// Update Where - Delete Where
		"collection update where": {help: "collection update where <coll> <query_json|path> <patch_json|path> - Updates items matching a query", handler: (*cli).handleUpdateWhere, category: "Item Operations"},
		"collection delete where": {help: "collection delete where <coll> <query_json|path> - Deletes items matching a query", handler: (*cli).handleDeleteWhere, category: "Item Operations"},
	}
}

func (c *cli) refreshAutocomplete() {
	if c.rlConfig != nil && c.rl != nil {
		c.rlConfig.AutoComplete = c.getCompleter()
		c.rl.SetConfig(c.rlConfig)
	}
}

// handleBegin handles the "begin" command to start a new transaction.
func (c *cli) handleBegin(_ string) error {
	if c.inTransaction {
		return errors.New("a transaction is already in progress")
	}
	status, msg, _, err := c.sendAndReadRaw(protocol.WriteBeginCommand)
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

// handleCommit handles the "commit" command to commit a transaction.
func (c *cli) handleCommit(_ string) error {
	if !c.inTransaction {
		return errors.New("no transaction is in progress to commit")
	}
	status, msg, _, err := c.sendAndReadRaw(protocol.WriteCommitCommand)
	if err != nil {
		return err
	}
	table := tablewriter.NewWriter(os.Stdout)
	table.Header([]string{"Status", "Message"})
	table.Append([]string{getStatusString(status), msg})
	table.Render()
	fmt.Println("---")
	c.inTransaction = false
	c.refreshAutocomplete()

	if status == protocol.StatusOk {
		fmt.Println(colorOK("√ Transaction committed successfully."))
	} else {
		fmt.Println(colorErr("Transaction failed on the server and was rolled back."))
	}
	return nil
}

// handleRollback handles the "rollback" command to abort a transaction safely under connMutex.
func (c *cli) handleRollback(_ string) error {
	if !c.inTransaction {
		return errors.New("no transaction is in progress to roll back")
	}
	status, msg, _, err := c.sendAndReadRaw(protocol.WriteRollbackCommand)
	if err != nil {
		return err
	}
	table := tablewriter.NewWriter(os.Stdout)
	table.Header([]string{"Status", "Message"})
	table.Append([]string{getStatusString(status), msg})
	table.Render()
	fmt.Println("---")
	c.inTransaction = false
	c.refreshAutocomplete()

	if status == protocol.StatusOk {
		fmt.Println(colorInfo("√ Transaction rolled back."))
	}
	return nil
}

// authenticateDirect ejecuta el comando AUTH directamente con strings exactos (soporta contraseñas con espacios).
func (c *cli) authenticateDirect(username, password string) error {
	if c.isAuthenticated {
		return errors.New("you are already logged in")
	}
	status, msg, _, err := c.sendAndReadRaw(func(w io.Writer) error {
		return protocol.WriteAuthenticateCommand(w, username, password)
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
		c.currentUser = username
		c.invalidateCollectionCache()
		c.refreshAutocomplete()
		fmt.Println(colorOK(fmt.Sprintf("√ Login successful. Welcome, %s!", c.currentUser)))
		return nil
	}
	return errors.New("authentication failed")
}

// handleLogin handles the "login" command supporting quoted passwords with spaces or hidden interactive prompt.
func (c *cli) handleLogin(args string) error {
	if c.isAuthenticated {
		return errors.New("you are already logged in")
	}
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) < 1 || len(tokens) > 2 {
		return errors.New("usage: login <username> [<password>]")
	}
	username := tokens[0]
	var password string
	if len(tokens) == 2 {
		password = tokens[1]
	} else if c.rl != nil {
		pwBytes, pwErr := c.rl.ReadPassword("Password: ")
		if pwErr != nil {
			return pwErr
		}
		password = string(pwBytes)
	}
	if password == "" {
		return errors.New("password cannot be empty")
	}
	return c.authenticateDirect(username, password)
}

// handleHelp handles the "help" command.
func (c *cli) handleHelp(_ string) error {
	fmt.Println(colorInfo("\nLunaDB CLI Help"))
	fmt.Println("---------------------")
	fmt.Println("All commands require their full name. Inline JSON with spaces and quoted passwords (\"...\") are supported.")
	fmt.Println("---------------------")
	categories := make(map[string][]string)
	for cmdName, cmdDetails := range c.commands {
		if cmdDetails.category == "" {
			continue
		}
		categories[cmdDetails.category] = append(categories[cmdDetails.category], cmdName)
	}
	categoryNames := make([]string, 0, len(categories))
	for name := range categories {
		categoryNames = append(categoryNames, name)
	}
	sort.Strings(categoryNames)
	for _, category := range categoryNames {
		fmt.Printf("\n%s%s%s\n", colorOK("== "), colorOK(category), colorOK(" =="))
		table := tablewriter.NewWriter(os.Stdout)
		table.Header([]string{"Command", "Description"})
		cmds := categories[category]
		sort.Strings(cmds)
		for _, cmd := range cmds {
			if details, exists := c.commands[cmd]; exists {
				table.Append([]string{cmd, details.help})
			}
		}
		table.Render()
	}
	fmt.Println("---------------------")
	return nil
}

func (c *cli) handleExit(_ string) error {
	return ErrExit
}

func (c *cli) handleClear(_ string) error {
	clearScreen()
	return nil
}

// handleUserCreate handles the "user create" command.
func (c *cli) handleUserCreate(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 3 {
		return errors.New("usage: user create <username> <password> <permissions_json|path>")
	}
	username, password, jsonArg := tokens[0], tokens[1], tokens[2]

	jsonPayload, err := c.getJSONPayload(jsonArg)
	if err != nil {
		return err
	}

	return c.sendAndRead("user create", func(w io.Writer) error {
		return protocol.WriteUserCreateCommand(w, username, password, jsonPayload)
	})
}

// handleUserUpdate handles the "user update" command.
func (c *cli) handleUserUpdate(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: user update <username> <permissions_json|path>")
	}
	username, jsonArg := tokens[0], tokens[1]

	jsonPayload, err := c.getJSONPayload(jsonArg)
	if err != nil {
		return err
	}

	return c.sendAndRead("user update", func(w io.Writer) error {
		return protocol.WriteUserUpdateCommand(w, username, jsonPayload)
	})
}

// handleUserDelete handles the "user delete" command.
func (c *cli) handleUserDelete(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: user delete <username>")
	}
	return c.sendAndRead("user delete", func(w io.Writer) error {
		return protocol.WriteUserDeleteCommand(w, tokens[0])
	})
}

// handleChangePassword handles the "update password" command supporting quoted passwords or masked prompt.
func (c *cli) handleChangePassword(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) < 1 || len(tokens) > 2 {
		return errors.New("usage: update password <target_username> [<new_password>]")
	}
	targetUser := tokens[0]
	var newPass string
	if len(tokens) == 2 {
		newPass = tokens[1]
	} else if c.rl != nil {
		pwBytes, pwErr := c.rl.ReadPassword(fmt.Sprintf("New password for '%s': ", targetUser))
		if pwErr != nil {
			return pwErr
		}
		newPass = string(pwBytes)
	}
	if newPass == "" {
		return errors.New("new password cannot be empty")
	}
	return c.sendAndRead("update password", func(w io.Writer) error {
		return protocol.WriteChangeUserPasswordCommand(w, targetUser, newPass)
	})
}

// handleBackup handles the "backup" command.
func (c *cli) handleBackup(_ string) error {
	return c.sendAndRead("backup", protocol.WriteBackupCommand)
}

// handleRestore handles the "restore" command.
func (c *cli) handleRestore(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: restore <backup_name>")
	}
	defer c.invalidateCollectionCache()
	return c.sendAndRead("restore", func(w io.Writer) error {
		return protocol.WriteRestoreCommand(w, tokens[0])
	})
}

// handleCollectionCreate handles the "collection create" command.
func (c *cli) handleCollectionCreate(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: collection create <name>")
	}
	defer c.invalidateCollectionCache()
	return c.sendAndRead("collection create", func(w io.Writer) error {
		return protocol.WriteCollectionCreateCommand(w, tokens[0])
	})
}

// handleCollectionDelete prompts confirmation WITHOUT holding connMutex (eliminates Tab deadlock P2-12).
func (c *cli) handleCollectionDelete(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: collection delete <name>")
	}
	collName := tokens[0]

	if c.rl != nil {
		// Desactivar autocompletado temporalmente durante el prompt (y/N) para una experiencia limpia.
		prevAuto := c.rlConfig.AutoComplete
		c.rlConfig.AutoComplete = nil
		c.rl.SetConfig(c.rlConfig)
		fmt.Println(colorInfo("Are you sure you want to delete collection? (y/N): "), collName)
		input, readErr := c.rl.Readline()
		c.rlConfig.AutoComplete = prevAuto
		c.rl.SetConfig(c.rlConfig)
		if readErr != nil {
			return readErr
		}
		if strings.ToLower(strings.TrimSpace(input)) != "y" {
			fmt.Println(colorInfo("Deletion cancelled."))
			return nil
		}
	}

	defer c.invalidateCollectionCache()
	return c.sendAndRead("collection delete", func(w io.Writer) error {
		return protocol.WriteCollectionDeleteCommand(w, collName)
	})
}

// handleCollectionList handles the "collection list" command.
func (c *cli) handleCollectionList(_ string) error {
	return c.sendAndRead("collection list", protocol.WriteCollectionListCommand)
}

// handleIndexCreate handles the "collection index create" command.
func (c *cli) handleIndexCreate(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection index create <collection> <field_name>")
	}
	return c.sendAndRead("collection index create", func(w io.Writer) error {
		return protocol.WriteCollectionIndexCreateCommand(w, tokens[0], tokens[1])
	})
}

// handleIndexDelete handles the "collection index delete" command.
func (c *cli) handleIndexDelete(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection index delete <collection> <field_name>")
	}
	return c.sendAndRead("collection index delete", func(w io.Writer) error {
		return protocol.WriteCollectionIndexDeleteCommand(w, tokens[0], tokens[1])
	})
}

// handleIndexList handles the "collection index list" command.
func (c *cli) handleIndexList(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: collection index list <collection>")
	}
	return c.sendAndRead("collection index list", func(w io.Writer) error {
		return protocol.WriteCollectionIndexListCommand(w, tokens[0])
	})
}

// handleItemSet handles the "collection item set" command.
func (c *cli) handleItemSet(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) < 2 || len(tokens) > 3 {
		return errors.New("usage: collection item set <coll> [<key>] <value_json|path>")
	}

	collName := tokens[0]
	var key, jsonArg string
	if len(tokens) == 2 {
		key = ""
		jsonArg = tokens[1]
	} else {
		key = tokens[1]
		jsonArg = tokens[2]
	}

	jsonPayload, err := c.getJSONPayload(jsonArg)
	if err != nil {
		return fmt.Errorf("failed to parse JSON payload: %w", err)
	}
	if len(jsonPayload) == 0 {
		return errors.New("BSON payload cannot be empty")
	}

	return c.sendAndRead("collection item set", func(w io.Writer) error {
		return protocol.WriteCollectionItemSetCommand(w, collName, key, jsonPayload)
	})
}

// handleItemGet handles the "collection item get" command.
func (c *cli) handleItemGet(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection item get <collection> <key>")
	}
	return c.sendAndRead("collection item get", func(w io.Writer) error {
		return protocol.WriteCollectionItemGetCommand(w, tokens[0], tokens[1])
	})
}

// handleItemDelete handles the "collection item delete" command.
func (c *cli) handleItemDelete(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection item delete <collection> <key>")
	}
	return c.sendAndRead("collection item delete", func(w io.Writer) error {
		return protocol.WriteCollectionItemDeleteCommand(w, tokens[0], tokens[1])
	})
}

// handleItemList handles the "collection item list" command.
func (c *cli) handleItemList(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 1 {
		return errors.New("usage: collection item list <collection>")
	}
	return c.sendAndRead("collection item list", func(w io.Writer) error {
		return protocol.WriteCollectionItemListCommand(w, tokens[0])
	})
}

// handleItemUpdate handles the "collection item update" command.
func (c *cli) handleItemUpdate(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 3 {
		return errors.New("usage: collection item update <coll> <key> <patch_json|path>")
	}
	collName, key, jsonArg := tokens[0], tokens[1], tokens[2]

	jsonPayload, err := c.getJSONPayload(jsonArg)
	if err != nil {
		return err
	}

	return c.sendAndRead("collection item update", func(w io.Writer) error {
		return protocol.WriteCollectionItemUpdateCommand(w, collName, key, jsonPayload)
	})
}

// handleQuery handles the "collection query" command.
func (c *cli) handleQuery(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection query <coll> <query_json|path>")
	}

	jsonPayload, err := c.getJSONPayload(tokens[1])
	if err != nil {
		return err
	}

	return c.sendAndRead("collection query", func(w io.Writer) error {
		return protocol.WriteCollectionQueryCommand(w, tokens[0], jsonPayload)
	})
}

// handleItemSetMany handles the "collection item set many" command.
func (c *cli) handleItemSetMany(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection item set many <coll> <json_array|path>")
	}

	jsonPayload, err := c.getJSONPayload(tokens[1])
	if err != nil {
		return err
	}

	return c.sendAndRead("collection item set many", func(w io.Writer) error {
		return protocol.WriteCollectionItemSetManyCommand(w, tokens[0], jsonPayload)
	})
}

// handleItemUpdateMany handles the "collection item update many" command.
func (c *cli) handleItemUpdateMany(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection item update many <coll> <patch_json_array|path>")
	}

	jsonPayload, err := c.getJSONPayload(tokens[1])
	if err != nil {
		return err
	}

	return c.sendAndRead("collection item update many", func(w io.Writer) error {
		return protocol.WriteCollectionItemUpdateManyCommand(w, tokens[0], jsonPayload)
	})
}

// handleItemDeleteMany handles the "collection item delete many" command.
func (c *cli) handleItemDeleteMany(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection item delete many <coll> <keys_json_array|path>")
	}

	rawJSON, err := c.getRawFileOrString(tokens[1])
	if err != nil {
		return err
	}

	var keysToDelete []string
	if err := stdjson.Unmarshal(rawJSON, &keysToDelete); err != nil {
		return fmt.Errorf("invalid keys JSON array: %w", err)
	}

	return c.sendAndRead("collection item delete many", func(w io.Writer) error {
		return protocol.WriteCollectionItemDeleteManyCommand(w, tokens[0], keysToDelete)
	})
}

// handleUpdateWhere handles the "collection update where" command supporting inline JSON with arbitrary spaces (P2-15).
func (c *cli) handleUpdateWhere(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 3 {
		return errors.New("usage: collection update where <coll> <query_json|path> <patch_json|path>")
	}

	queryPayload, err := c.getJSONPayload(tokens[1])
	if err != nil {
		return err
	}

	patchPayload, err := c.getJSONPayload(tokens[2])
	if err != nil {
		return err
	}

	return c.sendAndRead("collection update where", func(w io.Writer) error {
		return protocol.WriteCollectionUpdateWhereCommand(w, tokens[0], queryPayload, patchPayload)
	})
}

// handleDeleteWhere handles the "collection delete where" command.
func (c *cli) handleDeleteWhere(args string) error {
	tokens, err := splitCLIArgs(args)
	if err != nil {
		return err
	}
	if len(tokens) != 2 {
		return errors.New("usage: collection delete where <coll> <query_json|path>")
	}

	queryPayload, err := c.getJSONPayload(tokens[1])
	if err != nil {
		return err
	}

	return c.sendAndRead("collection delete where", func(w io.Writer) error {
		return protocol.WriteCollectionDeleteWhereCommand(w, tokens[0], queryPayload)
	})
}
