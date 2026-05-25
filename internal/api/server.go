package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/hse-go/wildberries-search-now/internal/stoplist"
	"github.com/hse-go/wildberries-search-now/internal/top"
)

type Server struct {
	top      *top.Cache
	stopList *stoplist.List
}

type stopWordRequest struct {
	Word string `json:"word"`
}

func NewServer(topCache *top.Cache, stopList *stoplist.List) *Server {
	return &Server{top: topCache, stopList: stopList}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /top", s.handleTop)
	mux.HandleFunc("GET /stop-list", s.handleStopList)
	mux.HandleFunc("POST /stop-list", s.handleStopList)
	mux.HandleFunc("DELETE /stop-list", s.handleStopList)
	return mux
}

func (s *Server) GetTop() []top.Item {
	return s.top.Load()
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleTop(w http.ResponseWriter, r *http.Request) {
	items := s.GetTop()
	if raw := r.URL.Query().Get("n"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "n must be a non-negative integer")
			return
		}
		if n < len(items) {
			items = items[:n]
		}
	}
	writeJSON(w, http.StatusOK, items)
}

func (s *Server) handleStopList(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, s.stopList.Snapshot())
	case http.MethodPost:
		word, err := readStopWord(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.stopList.Add(word)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodDelete:
		word, err := readStopWord(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.stopList.Remove(word)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func readStopWord(r *http.Request) (string, error) {
	word := r.URL.Query().Get("word")
	if word != "" {
		return word, nil
	}

	defer r.Body.Close()
	var req stopWordRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return "", errors.New("body must be JSON like {\"word\":\"...\"} or query must contain word")
	}
	if req.Word == "" {
		return "", errors.New("word is required")
	}
	return req.Word, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
