package main

import (
	"fmt"
	"lunadb/internal/protocol"
	"os"
	"strings"
	"time"

	"github.com/chzyer/readline"
	"go.mongodb.org/mongo-driver/bson"
)

// invalidateCollectionCache fuerza la recarga de nombres de colecciones tras operaciones DDL o restore.
func (c *cli) invalidateCollectionCache() {
	c.cacheMutex.Lock()
	c.colCache = nil
	c.colCacheTime = time.Time{}
	c.cacheMutex.Unlock()
}

// getCompleter returns the readline.AutoCompleter based on the user's authentication status and transaction state.
func (c *cli) getCompleter() readline.AutoCompleter {
	if !c.isAuthenticated {
		return readline.NewPrefixCompleter(
			readline.PcItem("hello"),
			readline.PcItem("login", readline.PcItem("token")),
			readline.PcItem("help"),
			readline.PcItem("exit"),
			readline.PcItem("clear"),
		)
	}

	baseItems := []readline.PrefixCompleterInterface{
		readline.PcItem("user",
			readline.PcItem("create"),
			readline.PcItem("update"),
			readline.PcItem("delete"),
		),
		readline.PcItem("update", readline.PcItem("password")),
		readline.PcItem("hello"),
		readline.PcItem("token", readline.PcItem("issue")),
		readline.PcItem("backup"),
		readline.PcItem("restore"),
		readline.PcItem("collection",
			readline.PcItem("create"),
			readline.PcItem("delete", readline.PcItemDynamic(c.fetchCollectionNames)),
			readline.PcItem("list"),
			readline.PcItem("analyze", readline.PcItemDynamic(c.fetchCollectionNames)),
			readline.PcItem("compact", readline.PcItemDynamic(c.fetchCollectionNames)),
			readline.PcItem("schema",
				readline.PcItem("set", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
				readline.PcItem("get", readline.PcItemDynamic(c.fetchCollectionNames)),
			),
			readline.PcItem("index",
				readline.PcItem("create",
					readline.PcItem("ex", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
					readline.PcItemDynamic(c.fetchCollectionNames),
				),
				readline.PcItem("delete", readline.PcItemDynamic(c.fetchCollectionNames)),
				readline.PcItem("list", readline.PcItemDynamic(c.fetchCollectionNames)),
			),
			readline.PcItem("item",
				readline.PcItem("get", readline.PcItemDynamic(c.fetchCollectionNames)),
				readline.PcItem("set", readline.PcItemDynamic(c.fetchCollectionNames)),
				readline.PcItem("delete", readline.PcItemDynamic(c.fetchCollectionNames)),
				readline.PcItem("update", readline.PcItemDynamic(c.fetchCollectionNames)),
				readline.PcItem("list", readline.PcItemDynamic(c.fetchCollectionNames)),
				readline.PcItem("set many", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
				readline.PcItem("delete many", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
				readline.PcItem("update many", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
			),
			readline.PcItem("query", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
			readline.PcItem("update where", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
			readline.PcItem("delete where", readline.PcItemDynamic(c.fetchCollectionNames, readline.PcItemDynamic(c.fetchJSONFileNames))),
		),
		readline.PcItem("clear"),
		readline.PcItem("help"),
		readline.PcItem("exit"),
	}

	if c.inTransaction {
		baseItems = append(baseItems,
			readline.PcItem("commit"),
			readline.PcItem("rollback"),
		)
	} else {
		baseItems = append(baseItems,
			readline.PcItem("begin"),
		)
	}

	return readline.NewPrefixCompleter(baseItems...)
}

// fetchCollectionNames consulta la lista de colecciones de forma sincronizada sin reintentar sobre un stream desincronizado.
func (c *cli) fetchCollectionNames(line string) []string {
	c.cacheMutex.Lock()
	if time.Since(c.colCacheTime) < 5*time.Second && c.colCache != nil {
		cached := append([]string(nil), c.colCache...)
		c.cacheMutex.Unlock()
		return filterSuggestions(cached, line)
	}
	c.cacheMutex.Unlock()

	status, _, dataBytes, err := c.sendAndReadRaw(protocol.WriteCollectionListCommand)
	if err != nil {
		fmt.Fprintln(os.Stderr, colorErr("Warning: Could not fetch collection names for autocompletion: %v", err))
		return nil
	}
	if status != protocol.StatusOk {
		return nil
	}

	var resp struct {
		List []string `bson:"list"`
	}
	if err := bson.Unmarshal(dataBytes, &resp); err != nil {
		return nil
	}

	c.cacheMutex.Lock()
	c.colCache = resp.List
	c.colCacheTime = time.Now()
	c.cacheMutex.Unlock()

	return filterSuggestions(resp.List, line)
}

func filterSuggestions(items []string, line string) []string {
	var prefix string
	if !strings.HasSuffix(line, " ") {
		parts := strings.Fields(line)
		if len(parts) > 0 {
			prefix = parts[len(parts)-1]
		}
	}

	var suggestions []string
	for _, item := range items {
		if strings.HasPrefix(item, prefix) {
			suggestions = append(suggestions, item)
		}
	}
	return suggestions
}

// fetchJSONFileNames dynamically fetches a list of JSON file names from the 'json' directory.
func (c *cli) fetchJSONFileNames(line string) []string {
	jsonDir := resolveJSONDir()
	files, err := os.ReadDir(jsonDir)
	if err != nil {
		return nil
	}

	var suggestions []string
	for _, file := range files {
		if !file.IsDir() && strings.HasSuffix(file.Name(), ".json") {
			suggestions = append(suggestions, file.Name())
		}
	}
	return filterSuggestions(suggestions, line)
}
