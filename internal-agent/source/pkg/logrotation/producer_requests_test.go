package logrotation

import (
	"encoding/xml"
	"regexp"
	"strings"
	"testing"
)

func TestBrokerPolicyKeepsOnlyProduceEvidenceInBoundedSeparateLog(t *testing.T) {
	var config struct {
		Files []struct {
			Name   string `xml:"name,attr"`
			Path   string `xml:"fileName,attr"`
			Filter struct {
				Regex string `xml:"regex,attr"`
			} `xml:"RegexFilter"`
			Layout struct {
				Pattern string `xml:"pattern,attr"`
			} `xml:"PatternLayout"`
			Strategy struct {
				Max string `xml:"max,attr"`
			} `xml:"DefaultRolloverStrategy"`
		} `xml:"Appenders>RollingFile"`
		Loggers []struct {
			Name       string `xml:"name,attr"`
			Additivity string `xml:"additivity,attr"`
		} `xml:"Loggers>Logger"`
	}
	body := KafkaBrokerLog4j2("/logs/broker&one", "broker.log")
	if err := xml.Unmarshal([]byte(body), &config); err != nil {
		t.Fatal(err)
	}
	if len(config.Files) != 2 || len(config.Loggers) != 1 || config.Loggers[0].Name != "kafka.request.logger" || config.Loggers[0].Additivity != "false" {
		t.Fatal(body)
	}
	request := config.Files[1]
	if request.Name != "ProducerRequests" || request.Path != "/logs/broker&one/producer-requests.log" || request.Strategy.Max != "3" || !strings.Contains(request.Layout.Pattern, "{UTC}") {
		t.Fatal(body)
	}
	filter := regexp.MustCompile(request.Filter.Regex)
	if !filter.MatchString(`Completed request: {"requestHeader":{"requestApiKey":0}}`) || filter.MatchString(`Completed request: {"requestHeader":{"requestApiKey":1}}`) || filter.MatchString(`Completed request: {"requestHeader":{"requestApiKey":10}}`) {
		t.Fatal("request filter does not isolate Produce requests")
	}
	if strings.Contains(KafkaLog4j2("/logs/controller", "controller.log"), "ProducerRequests") || strings.Contains(Log4j2("/logs/connect", "connect.log"), "ProducerRequests") {
		t.Fatal("broker telemetry leaked into another service policy")
	}
}
