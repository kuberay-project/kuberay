package http

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/rs/cors"
	"google.golang.org/protobuf/encoding/protojson"
)

// ErrUnsupportedMediaType is returned when a request uses a media type other than application/json.
var ErrUnsupportedMediaType = errors.New("unsupported media type: expected application/json")

// OutboundOnlyMarshaler delegates encoding to the embedded marshaler while rejecting inbound decoding.
type OutboundOnlyMarshaler struct {
	runtime.Marshaler
}

func (OutboundOnlyMarshaler) Unmarshal([]byte, any) error {
	return ErrUnsupportedMediaType
}

func (OutboundOnlyMarshaler) NewDecoder(io.Reader) runtime.Decoder {
	return runtime.DecoderFunc(func(any) error {
		return ErrUnsupportedMediaType
	})
}

// NewRuntimeServeMux returns a grpc-gateway ServeMux that decodes only application/json request bodies
// while preserving JSON encoding for responses matched via the wildcard MIME type.
func NewRuntimeServeMux(opts ...runtime.ServeMuxOption) *runtime.ServeMux {
	jsonMarshaler := &runtime.JSONPb{
		MarshalOptions: protojson.MarshalOptions{
			UseProtoNames:  false,
			UseEnumNumbers: true,
		},
		UnmarshalOptions: protojson.UnmarshalOptions{
			DiscardUnknown: true,
		},
	}

	muxOpts := []runtime.ServeMuxOption{
		runtime.WithMarshalerOption("application/json", jsonMarshaler),
		// Override MIMEWildcard because grpc-gateway defaults it to JSONPb for inbound decoding.
		runtime.WithMarshalerOption(runtime.MIMEWildcard, OutboundOnlyMarshaler{Marshaler: jsonMarshaler}),
		runtime.WithErrorHandler(runtime.DefaultHTTPErrorHandler),
	}
	muxOpts = append(muxOpts, opts...)
	return runtime.NewServeMux(muxOpts...)
}

// RequireJSONContentType rejects POST, PUT, and PATCH requests whose Content-Type is not
// application/json. Requests without a Content-Type header are permitted only when the body is empty.
func RequireJSONContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost, http.MethodPut, http.MethodPatch:
		default:
			next.ServeHTTP(w, r)
			return
		}

		ctValues := r.Header.Values("Content-Type")
		if len(ctValues) > 1 {
			http.Error(w, ErrUnsupportedMediaType.Error(), http.StatusUnsupportedMediaType)
			return
		}

		if len(ctValues) == 1 && strings.TrimSpace(ctValues[0]) != "" {
			mediaType, _, err := mime.ParseMediaType(ctValues[0])
			if err != nil || mediaType != "application/json" {
				http.Error(w, ErrUnsupportedMediaType.Error(), http.StatusUnsupportedMediaType)
				return
			}
			next.ServeHTTP(w, r)
			return
		}

		if r.ContentLength > 0 {
			http.Error(w, ErrUnsupportedMediaType.Error(), http.StatusUnsupportedMediaType)
			return
		}

		if r.ContentLength < 0 && r.Body != nil && r.Body != http.NoBody {
			var buf [1]byte
			n, err := r.Body.Read(buf[:])
			if n > 0 {
				http.Error(w, ErrUnsupportedMediaType.Error(), http.StatusUnsupportedMediaType)
				return
			}
			if err != nil && !errors.Is(err, io.EOF) {
				http.Error(w, "failed to read request body", http.StatusBadRequest)
				return
			}
			_ = r.Body.Close()
			r.Body = http.NoBody
		}

		next.ServeHTTP(w, r)
	})
}

// NewCrossOriginMiddleware validates cross-origin state-changing requests using Sec-Fetch-Site and
// Origin/Host checks, allowing origins explicitly permitted by corsAllowOrigin. When corsAllowOrigin
// is non-empty, CORS preflight and response headers are also handled for the configured origin.
func NewCrossOriginMiddleware(corsAllowOrigin string) func(http.Handler) http.Handler {
	origin := strings.TrimSpace(corsAllowOrigin)
	cop := http.NewCrossOriginProtection()

	var corsInstance *cors.Cors
	if origin != "" {
		corsInstance = cors.New(cors.Options{
			AllowedOrigins: []string{origin},
			AllowedMethods: []string{
				http.MethodGet, http.MethodPost,
				http.MethodPut, http.MethodPatch,
				http.MethodDelete, http.MethodOptions,
			},
		})
	}

	return func(next http.Handler) http.Handler {
		protected := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet, http.MethodHead, http.MethodOptions:
				next.ServeHTTP(w, r)
				return
			}

			if len(r.Header.Values("Origin")) > 1 {
				http.Error(w, "multiple Origin headers are not allowed", http.StatusForbidden)
				return
			}

			if err := cop.Check(r); err != nil {
				if corsInstance == nil || !corsInstance.OriginAllowed(r) {
					http.Error(w, err.Error(), http.StatusForbidden)
					return
				}
			}

			next.ServeHTTP(w, r)
		})

		if corsInstance != nil {
			return corsInstance.Handler(protected)
		}
		return protected
	}
}
