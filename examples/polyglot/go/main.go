// The sinval Go example: net/http and pgx, no ORM. Each write emits its hint in the same
// transaction, so a hint exists exactly when the change committed; each response carries the
// epoch of the data it returns.
//
//	DATABASE_URL=postgres://... ADDR=127.0.0.1:8000 go run .
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const tenant = "acme"

var (
	errForbidden = errors.New("forbidden")
	errNotFound  = errors.New("not found")
)

type app struct{ pool *pgxpool.Pool }

type task struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Done  bool   `json:"done"`
}

func main() {
	pool, err := pgxpool.New(context.Background(), os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	a := &app{pool}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /whoami", a.whoami)
	mux.HandleFunc("GET /projects/{pid}/tasks", a.authed(a.listTasks))
	mux.HandleFunc("POST /tasks/{id}/done", a.authed(a.markDone))
	mux.HandleFunc("POST /projects/{pid}/members/{user}/remove", a.authed(a.removeMember))

	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = "127.0.0.1:8000"
	}
	log.Printf("listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

// Demo only: trusts an x-demo-user header. A real app uses its session or token here.
func currentUser(r *http.Request) string { return r.Header.Get("x-demo-user") }

func (a *app) authed(h func(http.ResponseWriter, *http.Request, string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		user := currentUser(r)
		if user == "" {
			http.Error(w, "unauthenticated", http.StatusUnauthorized)
			return
		}
		switch err := h(w, r, user); {
		case err == nil:
		case errors.Is(err, errForbidden):
			http.Error(w, "forbidden", http.StatusForbidden)
		case errors.Is(err, errNotFound):
			http.Error(w, "not found", http.StatusNotFound)
		default:
			log.Print(err)
			http.Error(w, "internal error", http.StatusInternalServerError)
		}
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// inSnapshot runs fn in a REPEATABLE READ transaction and sets X-Sinval-Epoch to the epoch of
// what it read and wrote. sinval_epoch() is NULL under READ COMMITTED, where no single snapshot
// describes the data; the response is then unfenced rather than fenced wrongly.
func (a *app) inSnapshot(ctx context.Context, w http.ResponseWriter, fn func(pgx.Tx) error) error {
	tx, err := a.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(tx); err != nil {
		return err
	}
	var epoch *string
	if err := tx.QueryRow(ctx, `SELECT sinval_epoch()`).Scan(&epoch); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	if epoch != nil {
		w.Header().Set("X-Sinval-Epoch", *epoch)
	}
	return nil
}

func requireMember(ctx context.Context, tx pgx.Tx, user, projectID string) error {
	var member bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM project_members
		                WHERE tenant_id = $1 AND user_id = $2 AND project_id = $3::uuid)`,
		tenant, user, projectID).Scan(&member)
	if err != nil {
		return err
	}
	if !member {
		return errForbidden
	}
	return nil
}

// Forward auth for @sinvaljs/standalone (SINVAL_AUTH_MODE=forward): who is this request?
func (a *app) whoami(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	if user == "" {
		http.Error(w, "unauthenticated", http.StatusUnauthorized)
		return
	}
	writeJSON(w, map[string]string{"tenantId": tenant, "principalId": user})
}

func (a *app) listTasks(w http.ResponseWriter, r *http.Request, user string) error {
	ctx, projectID := r.Context(), r.PathValue("pid")
	tasks := []task{}
	err := a.inSnapshot(ctx, w, func(tx pgx.Tx) error {
		if err := requireMember(ctx, tx, user, projectID); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`SELECT id::text, title, done FROM tasks
			 WHERE tenant_id = $1 AND project_id = $2::uuid ORDER BY title`, tenant, projectID)
		if err != nil {
			return err
		}
		tasks, err = pgx.CollectRows(rows, pgx.RowToStructByPos[task])
		return err
	})
	if err != nil {
		return err
	}
	writeJSON(w, tasks)
	return nil
}

func (a *app) markDone(w http.ResponseWriter, r *http.Request, user string) error {
	ctx, taskID := r.Context(), r.PathValue("id")
	err := a.inSnapshot(ctx, w, func(tx pgx.Tx) error {
		var projectID string
		err := tx.QueryRow(ctx,
			`UPDATE tasks t SET done = true
			 WHERE t.id = $1::uuid AND t.tenant_id = $2
			   AND EXISTS (SELECT 1 FROM project_members m
			               WHERE m.tenant_id = t.tenant_id AND m.user_id = $3
			                 AND m.project_id = t.project_id)
			 RETURNING t.project_id::text`, taskID, tenant, user).Scan(&projectID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound
		}
		if err != nil {
			return err
		}
		// The hint commits with the update, or not at all.
		params, _ := json.Marshal(map[string]string{"projectId": projectID})
		_, err = tx.Exec(ctx,
			`SELECT sinval_emit_hint($1, 'project', $2::jsonb, 'task.changed', $3,
			                         notify_channel => 'sinval_wake')`,
			tenant, string(params), taskID)
		return err
	})
	if err != nil {
		return err
	}
	writeJSON(w, map[string]any{"id": taskID, "done": true})
	return nil
}

func (a *app) removeMember(w http.ResponseWriter, r *http.Request, user string) error {
	ctx, projectID, removed := r.Context(), r.PathValue("pid"), r.PathValue("user")
	err := pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		if err := requireMember(ctx, tx, user, projectID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`DELETE FROM project_members
			 WHERE tenant_id = $1 AND user_id = $2 AND project_id = $3::uuid`,
			tenant, removed, projectID); err != nil {
			return err
		}
		// Ends the user's open streams on this scope; the standalone service's authorization
		// function refuses them from now on.
		_, err := tx.Exec(ctx,
			`SELECT sinval_emit_revocation($1, $2,
			   sinval_scope_key('project', jsonb_build_object('projectId', $3::uuid::text)),
			   notify_channel => 'sinval_wake')`,
			tenant, removed, projectID)
		return err
	})
	if err != nil {
		return err
	}
	writeJSON(w, map[string]string{"removed": removed})
	return nil
}
