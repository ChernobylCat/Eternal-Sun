# Eternal-Sun

> **Real-time Quiz Platform** - Multiplayer quiz game engine featuring WebSocket synchronization and low-latency state management.

---

**Eternal-Sun** is a Kahoot-like multiplayer quiz platform built for high concurrency. It uses a Go backend to manage game state via WebSockets and a Next.js frontend for a reactive user experience.

## 🏗 Architecture

- **Backend (Go)**      : WebSocket hub, game state machine, Redis broadcast (optional).
- **Frontend (Next.js)**: Real-time UI updates, optimistic state rendering.

## 🛠 Tech Stack

| Component  | Tech                              |
|------------|-----------------------------------|
| **Server** | Go 1.22+, Gorilla WebSocket       |
| **Client** | Next.js 15, React 19, TailwindCSS |
| **State**  | In-memory (mvp) / Redis           |

## 🚀 Getting Started

### Backend
```bash
cd backend
go run ./cmd/server
```
Server runs on `localhost:8080`.

### Frontend
```bash
cd frontend
npm install
npm run dev
```
Client runs on `localhost:3000`.

## 📄 License
MIT
