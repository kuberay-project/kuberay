package dashboardclient

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	utiltypes "github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/types"
)

const (
	maxServeApplications          = 1024
	maxServeDeployments           = 4096
	maxServeDetailsExtractedBytes = 2 << 20 // 2 MiB
	maxListJobsCount              = 10000
	maxJobMetadataEntries         = 1024
	maxListJobsMetadataEntries    = 16384
	maxJobRuntimeEnvValues        = 4096
	maxListJobsRuntimeEnvValues   = 32768
	maxRuntimeEnvDepth            = 32
)

type responseBodyTooLargeError struct {
	maxBytes int64
}

func (e *responseBodyTooLargeError) Error() string {
	return fmt.Sprintf("response body exceeds maximum allowed size of %d bytes", e.maxBytes)
}

type responseStructureLimitError struct {
	msg string
}

func (e *responseStructureLimitError) Error() string {
	return e.msg
}

// limitedSnippetReader bounds the total number of bytes read from r while
// retaining the first snippetMax+1 bytes for truncated error reporting.
type limitedSnippetReader struct {
	r          io.Reader
	readErr    error
	snippet    []byte
	maxBytes   int64
	bytesRead  int64
	snippetMax int
	exceeded   bool
}

func newLimitedSnippetReader(r io.Reader, maxBytes int64) *limitedSnippetReader {
	return &limitedSnippetReader{
		r:          r,
		maxBytes:   maxBytes,
		snippetMax: maxErrorBodySnippetBytes,
	}
}

func (l *limitedSnippetReader) Read(p []byte) (int, error) {
	if l.exceeded {
		return 0, &responseBodyTooLargeError{maxBytes: l.maxBytes}
	}
	remaining := l.maxBytes - l.bytesRead + 1
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := l.r.Read(p)
	if n > 0 {
		if len(l.snippet) < l.snippetMax+1 {
			need := min(l.snippetMax+1-len(l.snippet), n)
			l.snippet = append(l.snippet, p[:need]...)
		}
		l.bytesRead += int64(n)
		if l.bytesRead > l.maxBytes {
			l.exceeded = true
			return 0, &responseBodyTooLargeError{maxBytes: l.maxBytes}
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		l.readErr = err
	}
	return n, err
}

func (l *limitedSnippetReader) snippetString() string {
	if !l.exceeded && l.readErr == nil && len(l.snippet) < l.snippetMax+1 {
		buf := make([]byte, l.snippetMax+1-len(l.snippet))
		_, _ = io.ReadFull(l, buf)
	}
	return truncateBodyForError(l.snippet)
}

// discardValue validates and skips a JSON value without allocating Go objects for it.
type discardValue struct{}

func (*discardValue) UnmarshalJSON([]byte) error {
	return nil
}

func classifyDecodeError(lr *limitedSnippetReader, err error, readAction, structLimitPrefix, unmarshalPrefix string) error {
	var tooLargeErr *responseBodyTooLargeError
	if errors.As(err, &tooLargeErr) || lr.exceeded {
		return fmt.Errorf("failed to read response when %s: %w", readAction, err)
	}
	if lr.readErr != nil {
		return fmt.Errorf("failed to read response when %s: %w", readAction, lr.readErr)
	}
	var structLimitErr *responseStructureLimitError
	if errors.As(err, &structLimitErr) {
		return fmt.Errorf("%s: %w", structLimitPrefix, err)
	}
	return fmt.Errorf("%s: %s", unmarshalPrefix, lr.snippetString())
}

func ensureJSONEOF(dec *json.Decoder) error {
	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("unexpected trailing JSON token %v", tok)
}

func readObjectStartOrNull(dec *json.Decoder, typeName string) (isObject bool, err error) {
	tok, err := dec.Token()
	if err != nil {
		return false, err
	}
	if tok == nil {
		return false, nil
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return false, fmt.Errorf("expected JSON object for %s, got %v", typeName, tok)
	}
	return true, nil
}

func readArrayStartOrNull(dec *json.Decoder, typeName string) (isArray bool, err error) {
	tok, err := dec.Token()
	if err != nil {
		return false, err
	}
	if tok == nil {
		return false, nil
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		return false, fmt.Errorf("expected JSON array for %s, got %v", typeName, tok)
	}
	return true, nil
}

func readObjectKey(dec *json.Decoder) (string, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", err
	}
	key, ok := tok.(string)
	if !ok {
		return "", fmt.Errorf("expected JSON object key string, got %T", tok)
	}
	return key, nil
}

func consumeCloseDelim(dec *json.Decoder, expected json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != expected {
		return fmt.Errorf("expected %q, got %v", expected, tok)
	}
	return nil
}

type serveDecodeState struct {
	appCount        int
	deploymentCount int
	extractedBytes  int
}

func (s *serveDecodeState) addExtractedBytes(n int) error {
	s.extractedBytes += n
	if s.extractedBytes > maxServeDetailsExtractedBytes {
		return &responseStructureLimitError{
			msg: fmt.Sprintf("serve details strings exceed maximum allowed size of %d bytes", maxServeDetailsExtractedBytes),
		}
	}
	return nil
}

func decodeServeDetails(r io.Reader) (*utiltypes.ServeDetails, error) {
	dec := json.NewDecoder(r)
	isObject, err := readObjectStartOrNull(dec, "ServeDetails")
	if err != nil {
		return nil, err
	}
	var details utiltypes.ServeDetails
	if !isObject {
		if err := ensureJSONEOF(dec); err != nil {
			return nil, err
		}
		return &details, nil
	}

	var state serveDecodeState
	for dec.More() {
		key, err := readObjectKey(dec)
		if err != nil {
			return nil, err
		}
		switch {
		case strings.EqualFold(key, "deploy_mode"):
			if err := decodeCountedString(dec, &details.DeployMode, &state); err != nil {
				return nil, err
			}
		case strings.EqualFold(key, "applications"):
			if err := decodeServeApplications(dec, &details.Applications, &state); err != nil {
				return nil, err
			}
		default:
			if err := dec.Decode(&discardValue{}); err != nil {
				return nil, err
			}
		}
	}
	if err := consumeCloseDelim(dec, '}'); err != nil {
		return nil, err
	}
	if err := ensureJSONEOF(dec); err != nil {
		return nil, err
	}
	return &details, nil
}

func decodeCountedString(dec *json.Decoder, dst *string, state *serveDecodeState) error {
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return state.addExtractedBytes(len(*dst))
}

func decodeServeApplications(dec *json.Decoder, apps *map[string]utiltypes.ServeApplicationDetails, state *serveDecodeState) error {
	isObject, err := readObjectStartOrNull(dec, "applications")
	if err != nil {
		return err
	}
	if !isObject {
		*apps = nil
		return nil
	}
	if *apps == nil {
		*apps = make(map[string]utiltypes.ServeApplicationDetails)
	}
	for dec.More() {
		appName, err := readObjectKey(dec)
		if err != nil {
			return err
		}
		state.appCount++
		if state.appCount > maxServeApplications {
			return &responseStructureLimitError{
				msg: fmt.Sprintf("serve details exceeds maximum allowed applications (%d)", maxServeApplications),
			}
		}
		if err := state.addExtractedBytes(len(appName)); err != nil {
			return err
		}
		appDetails, err := decodeServeApplicationDetails(dec, state)
		if err != nil {
			return err
		}
		(*apps)[appName] = appDetails
	}
	return consumeCloseDelim(dec, '}')
}

func decodeServeApplicationDetails(dec *json.Decoder, state *serveDecodeState) (utiltypes.ServeApplicationDetails, error) {
	var app utiltypes.ServeApplicationDetails
	isObject, err := readObjectStartOrNull(dec, "ServeApplicationDetails")
	if err != nil {
		return app, err
	}
	if !isObject {
		return app, nil
	}
	for dec.More() {
		key, err := readObjectKey(dec)
		if err != nil {
			return app, err
		}
		switch {
		case strings.EqualFold(key, "name"):
			if err := decodeCountedString(dec, &app.Name, state); err != nil {
				return app, err
			}
		case strings.EqualFold(key, "status"):
			if err := decodeCountedString(dec, &app.Status, state); err != nil {
				return app, err
			}
		case strings.EqualFold(key, "message"):
			if err := decodeCountedString(dec, &app.Message, state); err != nil {
				return app, err
			}
		case strings.EqualFold(key, "route_prefix"):
			if err := decodeCountedString(dec, &app.RoutePrefix, state); err != nil {
				return app, err
			}
		case strings.EqualFold(key, "docs_path"):
			if err := decodeCountedString(dec, &app.DocsPath, state); err != nil {
				return app, err
			}
		case strings.EqualFold(key, "deployments"):
			if err := decodeServeDeployments(dec, &app.Deployments, state); err != nil {
				return app, err
			}
		default:
			if err := dec.Decode(&discardValue{}); err != nil {
				return app, err
			}
		}
	}
	if err := consumeCloseDelim(dec, '}'); err != nil {
		return app, err
	}
	return app, nil
}

func decodeServeDeployments(dec *json.Decoder, deps *map[string]utiltypes.ServeDeploymentDetails, state *serveDecodeState) error {
	isObject, err := readObjectStartOrNull(dec, "deployments")
	if err != nil {
		return err
	}
	if !isObject {
		*deps = nil
		return nil
	}
	if *deps == nil {
		*deps = make(map[string]utiltypes.ServeDeploymentDetails)
	}
	for dec.More() {
		depName, err := readObjectKey(dec)
		if err != nil {
			return err
		}
		state.deploymentCount++
		if state.deploymentCount > maxServeDeployments {
			return &responseStructureLimitError{
				msg: fmt.Sprintf("serve details exceeds maximum allowed deployments (%d)", maxServeDeployments),
			}
		}
		if err := state.addExtractedBytes(len(depName)); err != nil {
			return err
		}
		depDetails, err := decodeServeDeploymentDetails(dec, state)
		if err != nil {
			return err
		}
		(*deps)[depName] = depDetails
	}
	return consumeCloseDelim(dec, '}')
}

func decodeServeDeploymentDetails(dec *json.Decoder, state *serveDecodeState) (utiltypes.ServeDeploymentDetails, error) {
	var dep utiltypes.ServeDeploymentDetails
	isObject, err := readObjectStartOrNull(dec, "ServeDeploymentDetails")
	if err != nil {
		return dep, err
	}
	if !isObject {
		return dep, nil
	}
	for dec.More() {
		key, err := readObjectKey(dec)
		if err != nil {
			return dep, err
		}
		switch {
		case strings.EqualFold(key, "name"):
			if err := decodeCountedString(dec, &dep.Name, state); err != nil {
				return dep, err
			}
		case strings.EqualFold(key, "status"):
			if err := decodeCountedString(dec, &dep.Status, state); err != nil {
				return dep, err
			}
		case strings.EqualFold(key, "message"):
			if err := decodeCountedString(dec, &dep.Message, state); err != nil {
				return dep, err
			}
		case strings.EqualFold(key, "route_prefix"):
			if err := decodeCountedString(dec, &dep.RoutePrefix, state); err != nil {
				return dep, err
			}
		default:
			if err := dec.Decode(&discardValue{}); err != nil {
				return dep, err
			}
		}
	}
	if err := consumeCloseDelim(dec, '}'); err != nil {
		return dep, err
	}
	return dep, nil
}

type jobDecodeBudget struct {
	metadataEntries    int
	maxMetadataEntries int
	runtimeEnvValues   int
	maxRuntimeEnvVals  int
}

func decodeRayJobInfo(r io.Reader) (*utiltypes.RayJobInfo, error) {
	dec := json.NewDecoder(r)
	budget := &jobDecodeBudget{
		maxMetadataEntries: maxJobMetadataEntries,
		maxRuntimeEnvVals:  maxJobRuntimeEnvValues,
	}
	info, err := decodeRayJobInfoFromDecoder(dec, budget)
	if err != nil {
		return nil, err
	}
	if err := ensureJSONEOF(dec); err != nil {
		return nil, err
	}
	return info, nil
}

func decodeRayJobList(r io.Reader) (*[]utiltypes.RayJobInfo, error) {
	dec := json.NewDecoder(r)
	isArray, err := readArrayStartOrNull(dec, "RayJobInfo list")
	if err != nil {
		return nil, err
	}
	var jobs []utiltypes.RayJobInfo
	if !isArray {
		if err := ensureJSONEOF(dec); err != nil {
			return nil, err
		}
		return &jobs, nil
	}

	budget := &jobDecodeBudget{
		maxMetadataEntries: maxListJobsMetadataEntries,
		maxRuntimeEnvVals:  maxListJobsRuntimeEnvValues,
	}
	jobs = make([]utiltypes.RayJobInfo, 0)
	for dec.More() {
		if len(jobs) >= maxListJobsCount {
			return nil, &responseStructureLimitError{
				msg: fmt.Sprintf("job list exceeds maximum allowed entries (%d)", maxListJobsCount),
			}
		}
		info, err := decodeRayJobInfoFromDecoder(dec, budget)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, *info)
	}
	if err := consumeCloseDelim(dec, ']'); err != nil {
		return nil, err
	}
	if err := ensureJSONEOF(dec); err != nil {
		return nil, err
	}
	return &jobs, nil
}

func decodeRayJobInfoFromDecoder(dec *json.Decoder, budget *jobDecodeBudget) (*utiltypes.RayJobInfo, error) {
	var info utiltypes.RayJobInfo
	isObject, err := readObjectStartOrNull(dec, "RayJobInfo")
	if err != nil {
		return nil, err
	}
	if !isObject {
		return &info, nil
	}
	for dec.More() {
		key, err := readObjectKey(dec)
		if err != nil {
			return nil, err
		}
		if err := decodeRayJobInfoField(dec, &info, key, budget); err != nil {
			return nil, err
		}
	}
	if err := consumeCloseDelim(dec, '}'); err != nil {
		return nil, err
	}
	return &info, nil
}

func decodeRayJobInfoField(dec *json.Decoder, info *utiltypes.RayJobInfo, key string, budget *jobDecodeBudget) error {
	switch {
	case strings.EqualFold(key, "error_type"):
		return dec.Decode(&info.ErrorType)
	case strings.EqualFold(key, "metadata"):
		return decodeMetadataMap(dec, &info.Metadata, budget)
	case strings.EqualFold(key, "runtime_env"):
		return decodeRuntimeEnv(dec, &info.RuntimeEnv, budget)
	case strings.EqualFold(key, "status"):
		return dec.Decode(&info.JobStatus)
	case strings.EqualFold(key, "entrypoint"):
		return dec.Decode(&info.Entrypoint)
	case strings.EqualFold(key, "job_id"):
		return dec.Decode(&info.JobId)
	case strings.EqualFold(key, "submission_id"):
		return dec.Decode(&info.SubmissionId)
	case strings.EqualFold(key, "message"):
		return dec.Decode(&info.Message)
	case strings.EqualFold(key, "start_time"):
		return dec.Decode(&info.StartTime)
	case strings.EqualFold(key, "end_time"):
		return dec.Decode(&info.EndTime)
	default:
		return dec.Decode(&discardValue{})
	}
}

func decodeMetadataMap(dec *json.Decoder, dst *map[string]string, budget *jobDecodeBudget) error {
	isObject, err := readObjectStartOrNull(dec, "metadata")
	if err != nil {
		return err
	}
	if !isObject {
		*dst = nil
		return nil
	}
	if *dst == nil {
		*dst = make(map[string]string)
	}
	for dec.More() {
		key, err := readObjectKey(dec)
		if err != nil {
			return err
		}
		budget.metadataEntries++
		if budget.metadataEntries > budget.maxMetadataEntries {
			return &responseStructureLimitError{
				msg: fmt.Sprintf("job metadata exceeds maximum allowed entries (%d)", budget.maxMetadataEntries),
			}
		}
		var val string
		if err := dec.Decode(&val); err != nil {
			return err
		}
		(*dst)[key] = val
	}
	return consumeCloseDelim(dec, '}')
}

func decodeRuntimeEnv(dec *json.Decoder, dst *utiltypes.RuntimeEnvType, budget *jobDecodeBudget) error {
	val, err := decodeRuntimeEnvValue(dec, budget, 0)
	if err != nil {
		return err
	}
	if val == nil {
		*dst = nil
		return nil
	}
	m, ok := val.(map[string]any)
	if !ok {
		return fmt.Errorf("expected JSON object for runtime_env, got %T", val)
	}
	*dst = m
	return nil
}

func decodeRuntimeEnvValue(dec *json.Decoder, budget *jobDecodeBudget, depth int) (any, error) {
	if depth > maxRuntimeEnvDepth {
		return nil, &responseStructureLimitError{
			msg: fmt.Sprintf("runtime_env exceeds maximum allowed nesting depth (%d)", maxRuntimeEnvDepth),
		}
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	budget.runtimeEnvValues++
	if budget.runtimeEnvValues > budget.maxRuntimeEnvVals {
		return nil, &responseStructureLimitError{
			msg: fmt.Sprintf("runtime_env exceeds maximum allowed values (%d)", budget.maxRuntimeEnvVals),
		}
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	switch delim {
	case '{':
		m := make(map[string]any)
		for dec.More() {
			key, err := readObjectKey(dec)
			if err != nil {
				return nil, err
			}
			v, err := decodeRuntimeEnvValue(dec, budget, depth+1)
			if err != nil {
				return nil, err
			}
			m[key] = v
		}
		if err := consumeCloseDelim(dec, '}'); err != nil {
			return nil, err
		}
		return m, nil
	case '[':
		arr := make([]any, 0)
		for dec.More() {
			v, err := decodeRuntimeEnvValue(dec, budget, depth+1)
			if err != nil {
				return nil, err
			}
			arr = append(arr, v)
		}
		if err := consumeCloseDelim(dec, ']'); err != nil {
			return nil, err
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}

func decodeJobLog(r io.Reader) (*utiltypes.RayJobLogsResponse, error) {
	dec := json.NewDecoder(r)
	isObject, err := readObjectStartOrNull(dec, "RayJobLogsResponse")
	if err != nil {
		return nil, err
	}
	var jobLog utiltypes.RayJobLogsResponse
	if !isObject {
		if err := ensureJSONEOF(dec); err != nil {
			return nil, err
		}
		return &jobLog, nil
	}
	for dec.More() {
		key, err := readObjectKey(dec)
		if err != nil {
			return nil, err
		}
		if strings.EqualFold(key, "logs") {
			if err := dec.Decode(&jobLog.Logs); err != nil {
				return nil, err
			}
		} else {
			if err := dec.Decode(&discardValue{}); err != nil {
				return nil, err
			}
		}
	}
	if err := consumeCloseDelim(dec, '}'); err != nil {
		return nil, err
	}
	if err := ensureJSONEOF(dec); err != nil {
		return nil, err
	}
	return &jobLog, nil
}
