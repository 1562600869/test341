package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type Marker struct {
	ID          int64   `json:"id"`
	Lat         float64 `json:"lat"`
	Lng         float64 `json:"lng"`
	Title       string  `json:"title"`
	Description string  `json:"description"`
	Type        string  `json:"type"`
	CreatedAt   string  `json:"created_at"`
}

type SSEClient struct {
	id      string
	channel chan []byte
}

var (
	db          *sql.DB
	clients     = make(map[string]*SSEClient)
	clientsMux  sync.Mutex
	nextConnID  int64
)

func initDB() error {
	var err error
	db, err = sql.Open("sqlite3", "./markers.db")
	if err != nil {
		return err
	}

	createTableSQL := `
	CREATE TABLE IF NOT EXISTS markers (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		lat REAL NOT NULL,
		lng REAL NOT NULL,
		title TEXT NOT NULL,
		description TEXT,
		type TEXT NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);`
	_, err = db.Exec(createTableSQL)
	return err
}

func haversineDistance(lat1, lon1, lat2, lon2 float64) float64 {
	const R = 6371
	dLat := (lat2 - lat1) * math.Pi / 180
	dLon := (lon2 - lon1) * math.Pi / 180
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*math.Pi/180)*math.Cos(lat2*math.Pi/180)*
		math.Sin(dLon/2)*math.Sin(dLon/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return R * c * 1000
}

func broadcastEvent(event string, data interface{}, skipConnID string) {
	payload := map[string]interface{}{
		"event": event,
		"data":  data,
	}
	jsonData, _ := json.Marshal(payload)

	clientsMux.Lock()
	defer clientsMux.Unlock()
	for id, client := range clients {
		if id == skipConnID {
			continue
		}
		select {
		case client.channel <- jsonData:
		default:
			close(client.channel)
			delete(clients, id)
		}
	}
}

func handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	nextConnID++
	connID := fmt.Sprintf("conn_%d", nextConnID)

	client := &SSEClient{
		id:      connID,
		channel: make(chan []byte, 10),
	}

	clientsMux.Lock()
	clients[connID] = client
	clientsMux.Unlock()

	defer func() {
		clientsMux.Lock()
		delete(clients, connID)
		close(client.channel)
		clientsMux.Unlock()
	}()

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	notify := r.Context().Done()
	go func() {
		<-notify
		clientsMux.Lock()
		delete(clients, connID)
		clientsMux.Unlock()
	}()

	initPayload, _ := json.Marshal(map[string]interface{}{
		"event": "connected",
		"data":  map[string]string{"connectionId": connID},
	})
	fmt.Fprintf(w, "data: %s\n\n", initPayload)
	flusher.Flush()

	for {
		select {
		case data := <-client.channel:
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

func handleMarkers(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Connection-Id")

	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	connID := r.Header.Get("X-Connection-Id")

	switch r.Method {
	case "GET":
		rows, err := db.Query("SELECT id, lat, lng, title, description, type, created_at FROM markers ORDER BY id")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		markers := []Marker{}
		for rows.Next() {
			var m Marker
			err := rows.Scan(&m.ID, &m.Lat, &m.Lng, &m.Title, &m.Description, &m.Type, &m.CreatedAt)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			markers = append(markers, m)
		}
		json.NewEncoder(w).Encode(markers)

	case "POST":
		var m Marker
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		result, err := db.Exec("INSERT INTO markers (lat, lng, title, description, type) VALUES (?, ?, ?, ?, ?)",
			m.Lat, m.Lng, m.Title, m.Description, m.Type)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		m.ID, _ = result.LastInsertId()
		m.CreatedAt = time.Now().Format(time.RFC3339)
		broadcastEvent("marker_add", m, connID)
		json.NewEncoder(w).Encode(m)

	case "PUT":
		var m Marker
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		_, err := db.Exec("UPDATE markers SET lat=?, lng=?, title=?, description=?, type=? WHERE id=?",
			m.Lat, m.Lng, m.Title, m.Description, m.Type, m.ID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		broadcastEvent("marker_update", m, connID)
		json.NewEncoder(w).Encode(m)

	case "DELETE":
		idStr := r.URL.Query().Get("id")
		connID := r.URL.Query().Get("connectionId")
		id, _ := strconv.ParseInt(idStr, 10, 64)
		_, err := db.Exec("DELETE FROM markers WHERE id=?", id)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		broadcastEvent("marker_delete", map[string]int64{"id": id}, connID)
		json.NewEncoder(w).Encode(map[string]string{"status": "success"})
	}
}

func handleDistance(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if r.Method == "GET" {
		lat1, _ := strconv.ParseFloat(r.URL.Query().Get("lat1"), 64)
		lon1, _ := strconv.ParseFloat(r.URL.Query().Get("lon1"), 64)
		lat2, _ := strconv.ParseFloat(r.URL.Query().Get("lat2"), 64)
		lon2, _ := strconv.ParseFloat(r.URL.Query().Get("lon2"), 64)

		distance := haversineDistance(lat1, lon1, lat2, lon2)
		json.NewEncoder(w).Encode(map[string]float64{"distance": distance})
	}
}

func main() {
	if err := initDB(); err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	fs := http.FileServer(http.Dir("./static"))
	http.Handle("/", fs)
	http.HandleFunc("/api/markers", handleMarkers)
	http.HandleFunc("/api/sse", handleSSE)
	http.HandleFunc("/api/distance", handleDistance)

	log.Println("Server starting on :8080...")
	log.Println("Visit http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
