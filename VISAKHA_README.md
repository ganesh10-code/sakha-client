# Vi-Sakha Chat Client (LibreChat Fork) — `sakha-client-main`

> PR Reviewer Note: This is a customized fork of LibreChat. Core LibreChat remains intact. Changes are additive.

## Purpose

This repository is the user-facing chat application for Vi-Sakha.

Main custom features:

* Source Traceability for every answer
* Feedback loop (👍 / 👎)
* Vi-Sakha branding
* RAG integration with `visakha-main`

---

# Key Highlights (Important for PR Review)

# 🔍 Source Traceability

Every assistant response stores:

* `sourceType`
* `confidenceScore`
* `matchedQuestion`
* `normalizedQuery`
* `queryLogId`

Sources:

* `FAQ_DB`
* `GOLDEN_DB`
* `LLM_FALLBACK`

This allows admins to trace every answer back to its origin.

---

# 👍 Feedback Options

User ratings are forwarded to backend intelligence layer.

## Behavior:

### FAQ_DB / GOLDEN_DB

* Analytics only

### LLM_FALLBACK

* 👍 Good answer → review candidate
* 👎 Bad answer → correction queue

This creates a self-improving chatbot.

---

# ⚡ Major Reliability Fix

Before:

FAQ hits still called Gemini streaming → crash risk.

After:

* FAQ / GOLDEN hits bypass Gemini completely
* Direct trusted answers returned instantly
* Gemini used only for fallback queries

---

# Main Files Modified

## Backend

* `api/server/services/RagService.js`
* `api/server/controllers/agents/request.js`
* `api/server/routes/messages.js`

## Frontend

* `MessageEndpointIcon.tsx`
* `MinimalIcon.tsx`

## Config

* `librechat.yaml`
* `.env`

---

# Architecture

```text
User Browser
   ↓
Chat UI (3090)
   ↓
LibreChat Backend (3080)
   ↓
Vi-Sakha API (3091)

Every Query:
→ RAG Search
→ Source Metadata
→ Query Logging

Every Feedback:
→ Review Queue
→ Analytics
```

---

# Tech Stack

* LibreChat
* React
* Node.js
* MongoDB
* Gemini API
* Vi-Sakha RAG backend

---

# Run Locally

## Backend

```bash
cd sakha-client-main
npm install
npm run backend:dev
```

## Frontend

```bash
cd sakha-client-main
npm run frontend:dev
```

## URLs

* Chat UI: http://localhost:3090
* Backend: http://localhost:3080
* RAG API: http://localhost:3091

---

# Why This PR Matters

This PR upgrades LibreChat into a production-ready institutional assistant with:

* traceable answers
* user feedback learning loop
* branded experience
* reliable RAG-first architecture
