package httpapi

import (
	"net/http"
	"strconv"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (s *Server) sessionEvents(writer http.ResponseWriter, request *http.Request) {
	id, apiError := sessionID(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	updates, unsubscribe, err := s.manager.Subscribe(id)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	defer unsubscribe()

	snapshot, err := s.manager.GetSession(request.Context(), id)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	cursor, supplied, apiError := eventCursor(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	stream, apiError := NewSSEWriter(writer)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}

	last := uint64(0)
	if !supplied || cursor > snapshot.Projection.Revision {
		last = snapshot.Projection.Revision
		if err := stream.Send("snapshot", strconv.FormatUint(last, 10), sessionResponse(snapshot)); err != nil {
			return
		}
	} else {
		last = cursor
		truncated, err := s.writeReplay(request, stream, id, &last)
		if err != nil {
			s.logger.Error("replay SSE events", "session_id", id, "error", err)
			return
		}
		if truncated {
			last = snapshot.Projection.Revision
			if err := stream.Send("snapshot", strconv.FormatUint(last, 10), sessionResponse(snapshot)); err != nil {
				return
			}
		}
	}
	truncated, err := s.writeReplay(request, stream, id, &last)
	if err != nil {
		s.logger.Error("replay live SSE events", "session_id", id, "error", err)
		return
	}
	if truncated {
		last = snapshot.Projection.Revision
		if err := stream.Send("snapshot", strconv.FormatUint(last, 10), sessionResponse(snapshot)); err != nil {
			return
		}
	}

	for {
		select {
		case <-request.Context().Done():
			return
		case event, open := <-updates:
			if !open {
				return
			}
			if event.Revision <= last {
				continue
			}
			if err := writeEvent(stream, event); err != nil {
				return
			}
			last = event.Revision
		}
	}
}

func (s *Server) writeReplay(request *http.Request, stream *SSEWriter, id domain.SessionID, last *uint64) (bool, error) {
	events, truncated, err := s.manager.EventsAfter(request.Context(), id, *last)
	if err != nil {
		return false, err
	}
	if truncated {
		return true, nil
	}
	for _, event := range events {
		if event.Revision <= *last {
			continue
		}
		if err := writeEvent(stream, event); err != nil {
			return false, err
		}
		*last = event.Revision
	}
	return false, nil
}

func writeEvent(stream *SSEWriter, event session.Event) error {
	return stream.Send("session.update", strconv.FormatUint(event.Revision, 10), event)
}

func eventCursor(request *http.Request) (uint64, bool, *Error) {
	header := request.Header.Get("Last-Event-ID")
	query := request.URL.Query().Get("after")
	if header != "" && query != "" && header != query {
		return 0, false, BadRequest("Last-Event-ID and after must match")
	}
	raw := header
	if raw == "" {
		raw = query
	}
	if raw == "" {
		return 0, false, nil
	}
	revision, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false, BadRequest("event cursor must be an unsigned integer")
	}
	return revision, true, nil
}
