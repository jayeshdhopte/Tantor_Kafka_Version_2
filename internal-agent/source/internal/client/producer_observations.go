package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

type producerLogFiles struct {
	Log      string `json:"log"`
	Metadata string `json:"metadata"`
}
type producerSource struct {
	ID             string `json:"id"`
	ClusterID      string `json:"clusterId"`
	KafkaClusterID string `json:"kafkaClusterId"`
	Unit           string `json:"unit"`
}
type producerObservation struct {
	Topic    string    `json:"topic"`
	TopicID  string    `json:"topicId"`
	ClientIP string    `json:"clientIp"`
	ClientID string    `json:"clientId"`
	LastSeen time.Time `json:"lastSeen"`
}
type producerReport struct {
	SourceID       string                `json:"sourceId"`
	KafkaClusterID string                `json:"kafkaClusterId"`
	CapturedAt     time.Time             `json:"capturedAt"`
	Available      bool                  `json:"available"`
	Truncated      bool                  `json:"truncated"`
	Producers      []producerObservation `json:"producers"`
}

var producerConnection = regexp.MustCompile(`^[\[\]a-fA-F0-9:.]+:[0-9]+-([\[\]a-fA-F0-9:.]+):[0-9]+(?:-[0-9]+)*$`)
var producerTimestamp = regexp.MustCompile(`^\[?(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?)`)
var producerTopic = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)
var producerTopicID = regexp.MustCompile(`^[A-Za-z0-9_-]{22}$`)

// RunProducerObservations reads only explicitly configured broker request logs.
func (c *APIClient) RunProducerObservations(ctx context.Context, token, configuration string) {
	var files map[string]producerLogFiles
	if !logTokenPattern.MatchString(token) || !logHostPattern.MatchString(c.cfg.Agent.HostID) ||
		json.Unmarshal([]byte(configuration), &files) != nil || len(files) == 0 {
		return
	}
	endpoint, err := c.endpoint("/api/v1/agents/" + c.cfg.Agent.HostID + "/producer-observations")
	if err != nil {
		return
	}
	client := *c.httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		if err := c.reportProducers(ctx, &client, endpoint, token, files); err != nil && ctx.Err() == nil {
			slog.Warn("Producer IP reporting failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *APIClient) reportProducers(ctx context.Context, client *http.Client, endpoint, token string, files map[string]producerLogFiles) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Tantor-Log-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	var sources []producerSource
	err = json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&sources)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("source lookup HTTP %d", resp.StatusCode)
	}
	if err != nil {
		return err
	}
	for _, source := range sources {
		paths, configured := files[source.Unit]
		if !configured {
			continue
		}
		report := collectProducers(source, paths, time.Now().UTC())
		if !report.Available {
			slog.Warn("Producer request log unavailable", "unit", source.Unit)
		}
		body, err := json.Marshal(report)
		if err != nil {
			return err
		}
		if len(body) > 512*1024 {
			return fmt.Errorf("producer report exceeds size limit")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tantor-Log-Token", token)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("report HTTP %d", resp.StatusCode)
		}
	}
	return nil
}

func collectProducers(source producerSource, paths producerLogFiles, now time.Time) producerReport {
	report := producerReport{SourceID: source.ID, KafkaClusterID: source.KafkaClusterID,
		CapturedAt: now, Producers: []producerObservation{}}
	meta, err := os.ReadFile(paths.Metadata)
	if err != nil || len(meta) > 64*1024 {
		return report
	}
	matched := false
	for _, line := range strings.Split(string(meta), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if ok && key == "cluster.id" && value == source.KafkaClusterID {
			matched = true
		}
	}
	if !matched {
		return report
	}
	file, err := os.Open(paths.Log)
	if err != nil {
		return report
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return report
	}
	const scanLimit = 4 * 1024 * 1024
	start := max(int64(0), info.Size()-scanLimit)
	if _, err = file.Seek(start, io.SeekStart); err != nil {
		return report
	}
	report.Truncated = start > 0
	scanner := bufio.NewScanner(io.LimitReader(file, scanLimit))
	scanner.Buffer(make([]byte, 64*1024), 512*1024)
	if start > 0 {
		scanner.Scan()
	} // A tail read may start in the middle of a line.
	unique := make(map[string]producerObservation)
	for scanner.Scan() {
		for _, observation := range parseProducerRequest(scanner.Text(), now) {
			key := observation.ClientIP + "\x00" + observation.ClientID + "\x00" + observation.Topic + "\x00" + observation.TopicID
			if previous, ok := unique[key]; ok {
				if observation.LastSeen.After(previous.LastSeen) {
					unique[key] = observation
				}
			} else if len(unique) < 1000 {
				unique[key] = observation
			} else {
				report.Truncated = true
			}
		}
	}
	if scanner.Err() != nil {
		report.Truncated = true
	}
	report.Available = scanner.Err() == nil
	for _, row := range unique {
		report.Producers = append(report.Producers, row)
	}
	return report
}

func parseProducerRequest(line string, now time.Time) []producerObservation {
	const marker = "Completed request:"
	index := strings.Index(line, marker)
	if index < 0 {
		return nil
	}
	stamp := producerTimestamp.FindStringSubmatch(line)
	if len(stamp) != 2 {
		return nil
	}
	text := strings.ReplaceAll(stamp[1], ",", ".")
	var seen time.Time
	var err error
	if strings.HasSuffix(text, "Z") || regexp.MustCompile(`[+-]\d{2}:?\d{2}$`).MatchString(text) {
		seen, err = time.Parse(time.RFC3339Nano, strings.Replace(text, " ", "T", 1))
	} else {
		seen, err = time.ParseInLocation("2006-01-02T15:04:05.999999999", strings.Replace(text, " ", "T", 1), time.Local)
	}
	if err != nil || seen.Before(now.Add(-15*time.Minute)) || seen.After(now.Add(30*time.Second)) {
		return nil
	}
	var request struct {
		Header struct {
			Key      int    `json:"requestApiKey"`
			ClientID string `json:"clientId"`
		} `json:"requestHeader"`
		Request struct {
			Topics []struct {
				Name string `json:"name"`
				ID   string `json:"topicId"`
			} `json:"topicData"`
		} `json:"request"`
		Connection string `json:"connection"`
	}
	if json.NewDecoder(strings.NewReader(line[index+len(marker):])).Decode(&request) != nil ||
		request.Header.Key != 0 || strings.TrimSpace(request.Header.ClientID) == "" || len(request.Header.ClientID) > 255 {
		return nil
	}
	peer := producerConnection.FindStringSubmatch(request.Connection)
	if len(peer) != 2 {
		return nil
	}
	ip := net.ParseIP(strings.Trim(peer[1], "[]"))
	if ip == nil {
		return nil
	}
	var rows []producerObservation
	for _, topic := range request.Request.Topics {
		if !producerTopic.MatchString(topic.Name) && !producerTopicID.MatchString(topic.ID) {
			continue
		}
		rows = append(rows, producerObservation{Topic: topic.Name, TopicID: topic.ID,
			ClientIP: ip.String(), ClientID: request.Header.ClientID, LastSeen: seen.UTC()})
	}
	return rows
}
