package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/chzyer/readline"
)

var ErrExit = errors.New("exit requested by user")

type command struct {
	help     string
	handler  func(c *cli, args string) error
	category string
}

type cli struct {
	conn              net.Conn
	rl                *readline.Instance
	rlConfig          *readline.Config
	isAuthenticated   bool
	currentUser       string
	commands          map[string]command
	multiWordCommands []string
	connMutex         sync.Mutex
	inTransaction     bool

	cacheMutex   sync.Mutex
	colCache     []string
	colCacheTime time.Time
}

// newCLI creates a new command-line interface instance.
func newCLI(conn net.Conn) *cli {
	c := &cli{
		conn: conn,
	}
	c.commands = c.getCommands()

	var mwCmds []string
	for cmd := range c.commands {
		if strings.Contains(cmd, " ") {
			mwCmds = append(mwCmds, cmd)
		}
	}
	sort.Slice(mwCmds, func(i, j int) bool {
		return len(mwCmds[i]) > len(mwCmds[j])
	})
	c.multiWordCommands = mwCmds

	return c
}

// resolveHistoryFilePath obtiene una ruta portable y privada por usuario para el historial CLI (evita /tmp compartido).
func resolveHistoryFilePath() string {
	baseDir, err := os.UserConfigDir()
	if err != nil || baseDir == "" {
		baseDir, err = os.UserHomeDir()
		if err != nil || baseDir == "" {
			return ""
		}
	}
	histDir := filepath.Join(baseDir, "lunadb")
	if err := os.MkdirAll(histDir, 0700); err != nil {
		return ""
	}
	histFile := filepath.Join(histDir, "cli_history")
	if f, err := os.OpenFile(histFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600); err == nil {
		_ = f.Close()
		return histFile
	}
	return ""
}

// isSensitiveCommand identifica comandos cuyos argumentos incluyen contraseñas/tokens que jamás deben persistirse en el historial,
// normalizando espacios múltiples (strings.Fields) para impedir bypass por espaciado extra.
func isSensitiveCommand(cmdOrInput string) bool {
	norm := strings.ToLower(strings.Join(strings.Fields(cmdOrInput), " "))
	switch {
	case norm == "login" || strings.HasPrefix(norm, "login "):
		return true
	case norm == "user create" || strings.HasPrefix(norm, "user create "):
		return true
	case norm == "update password" || strings.HasPrefix(norm, "update password "):
		return true
	default:
		return false
	}
}

// run starts the main CLI loop and handles initial login.
func (c *cli) run(user, pass string) error {
	return c.runWithOptions(user, pass, "", "")
}

// runWithOptions negotiates Protocol v2.1 CmdHello, performs optional token or user/password login, and enters mainLoop.
func (c *cli) runWithOptions(user, pass, token, database string) error {
	c.rlConfig = &readline.Config{
		Prompt:                 "> ",
		HistoryFile:            resolveHistoryFilePath(),
		DisableAutoSaveHistory: true,
		AutoComplete:           c.getCompleter(),
		InterruptPrompt:        "^C",
		EOFPrompt:              "exit",
	}

	var err error
	c.rl, err = readline.NewEx(c.rlConfig)
	if err != nil {
		return fmt.Errorf("failed to initialize readline: %w", err)
	}
	defer c.rl.Close()

	_ = c.negotiateHelloQuiet(database)

	if token != "" {
		fmt.Println(colorInfo("Attempting automatic Fast-Auth token login..."))
		if err := c.authenticateTokenDirect(token); err != nil {
			fmt.Println(colorErr("Automatic token login failed: %v", err))
		}
	} else if user != "" {
		if pass == "" {
			pwBytes, pwErr := c.rl.ReadPassword(fmt.Sprintf("Password for '%s': ", user))
			if pwErr != nil {
				fmt.Println(colorErr("Password prompt cancelled. Please login manually."))
			} else {
				pass = string(pwBytes)
			}
		}
		if pass != "" {
			fmt.Println(colorInfo("Attempting automatic login for user ", user))
			if err := c.authenticateDirect(user, pass); err != nil {
				fmt.Println(colorErr("Automatic login failed. Please login manually."))
			}
		}
	}

	if !c.isAuthenticated {
		fmt.Println(colorInfo("Please login using: login <username> [<password>]"))
	}

	return c.mainLoop()
}

// mainLoop is the core loop that reads user input and executes commands.
func (c *cli) mainLoop() error {
	for {
		var prompt string
		if c.isAuthenticated && c.currentUser != "" {
			prompt = c.currentUser
		}
		if c.inTransaction {
			prompt += "[TX]"
		}
		prompt += "> "

		c.rl.SetPrompt(colorPrompt(prompt))

		input, err := c.rl.Readline()
		if err != nil {
			if errors.Is(err, readline.ErrInterrupt) || errors.Is(err, io.EOF) {
				if c.inTransaction {
					fmt.Println(colorErr("\n[!] Active transaction detected. Rolling back before exit..."))
					_ = c.handleRollback("")
				}
				if len(input) == 0 || errors.Is(err, io.EOF) {
					break
				}
				continue
			}
			return err
		}

		input = strings.TrimSpace(input)
		if input == "" {
			continue
		}

		cmd, args := c.getCommandAndRawArgs(input)
		if !isSensitiveCommand(cmd) && !isSensitiveCommand(input) {
			_ = c.rl.SaveHistory(input)
		}

		cmdSpec, found := c.commands[cmd]
		if !found {
			fmt.Println(colorErr("Error: Unknown command. Type 'help' for commands: %s", cmd))
			continue
		}

		if !c.isAuthenticated && cmd != "login" && cmd != "login token" && cmd != "hello" && cmd != "help" && cmd != "clear" && cmd != "exit" {
			fmt.Println(colorErr("Error: You must log in first. Use: login <username> [<password>]"))
			continue
		}

		startTime := time.Now()

		// NOTA CRÍTICA (P2-12): No mantenemos c.connMutex durante prompts interactivos (ej. confirmación de delete);
		// el mutex se adquiere únicamente alrededor de cada intercambio de red en c.sendAndRead / c.sendAndReadRaw.
		err = cmdSpec.handler(c, args)

		if err != nil {
			if errors.Is(err, ErrExit) {
				if c.inTransaction {
					fmt.Println(colorErr("\n[!] Active transaction detected. Rolling back before exit..."))
					_ = c.handleRollback("")
				}
				break
			}

			if errors.Is(err, io.EOF) ||
				errors.Is(err, net.ErrClosed) ||
				strings.Contains(err.Error(), "broken pipe") ||
				strings.Contains(err.Error(), "connection reset") ||
				strings.Contains(err.Error(), "forcibly closed") {
				fmt.Println(colorErr("\n[!] Connection to the server was lost. Exiting client safely..."))
				break
			}

			fmt.Println(colorErr("Command failed: %v", err))
		}

		duration := time.Since(startTime)
		if cmd != "clear" && cmd != "help" && cmd != "exit" {
			fmt.Println(colorInfo("Request time: ", duration.Round(time.Millisecond)))
		}
	}
	fmt.Println(colorInfo("\nExiting client. Goodbye!"))
	return nil
}
