package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/storage"
)

type Server struct {
	engine *engine.Engine
	mux    *http.ServeMux
}

func NewServer(eng *engine.Engine) *Server {
	s := &Server{engine: eng, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) routes() {
	s.mux.HandleFunc("POST /v1/workflows", s.createWorkflow)
	s.mux.HandleFunc("GET /v1/workflows/{id}", s.getWorkflow)
	s.mux.HandleFunc("POST /v1/executions", s.startExecution)
	s.mux.HandleFunc("GET /v1/executions/{id}", s.getExecution)
	s.mux.HandleFunc("POST /v1/executions/{id}/cancel", s.cancelExecution)
	s.mux.HandleFunc("POST /v1/executions/{id}/tasks/{taskId}/approval", s.resolveApproval)
}

func (s *Server) createWorkflow(w http.ResponseWriter, r *http.Request) {
	var wf model.Workflow
	if err := json.NewDecoder(r.Body).Decode(&wf); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := s.engine.RegisterWorkflow(&wf); err != nil {
		var verr model.ValidationErrors
		if errors.As(err, &verr) {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
				"error":  "validation_failed",
				"details": verr,
			})
			return
		}
		if errors.Is(err, storage.ErrAlreadyExists) {
			writeError(w, http.StatusConflict, "workflow already exists")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	saved, _ := s.engine.GetWorkflow(wf.ID)
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) getWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	wf, err := s.engine.GetWorkflow(id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "workflow not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, wf)
}

type startExecutionRequest struct {
	WorkflowID string         `json:"workflowId"`
	State      map[string]any `json:"state,omitempty"`
}

func (s *Server) startExecution(w http.ResponseWriter, r *http.Request) {
	var req startExecutionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.WorkflowID == "" {
		writeError(w, http.StatusBadRequest, "workflowId is required")
		return
	}
	ex, err := s.engine.StartExecution(req.WorkflowID, req.State)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "workflow not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, ex)
}

func (s *Server) getExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ex, err := s.engine.GetExecution(id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "execution not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ex)
}

type cancelRequest struct {
	GracePeriod string `json:"gracePeriod,omitempty"`
}

func (s *Server) cancelExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req cancelRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	grace := 5 * time.Second
	if req.GracePeriod != "" {
		if d, err := time.ParseDuration(req.GracePeriod); err == nil {
			grace = d
		}
	}
	if err := s.engine.CancelExecution(id, grace); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ex, _ := s.engine.GetExecution(id)
	writeJSON(w, http.StatusOK, ex)
}

func (s *Server) resolveApproval(w http.ResponseWriter, r *http.Request) {
	executionID := r.PathValue("id")
	taskID := r.PathValue("taskId")
	var req model.ApprovalRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := s.engine.ResolveApproval(executionID, taskID, req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ex, _ := s.engine.GetExecution(executionID)
	writeJSON(w, http.StatusOK, ex)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
