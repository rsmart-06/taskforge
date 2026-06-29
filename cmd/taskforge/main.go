package main

import (
	"log"
	"net/http"
	"os"

	"github.com/rsmart-06/taskforge/internal/api"
	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/storage"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

func main() {
	addr := ":8080"
	if v := os.Getenv("PORT"); v != "" {
		addr = ":" + v
	}

	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)
	srv := api.NewServer(eng)

	log.Printf("TaskForge listening on %s", addr)
	if err := http.ListenAndServe(addr, srv.Handler()); err != nil {
		log.Fatal(err)
	}
}
