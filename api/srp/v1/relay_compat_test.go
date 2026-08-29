package srpv1

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestV02FieldsAreAdditive(t *testing.T) {
	listenFields := (&ListenRequest{}).ProtoReflect().Descriptor().Fields()
	if field := listenFields.ByName(protoreflect.Name("client_version")); field == nil || field.Number() != 2 {
		t.Fatalf("ListenRequest.client_version = %v, want field 2", field)
	}
	connectFields := (&ConnectRequest{}).ProtoReflect().Descriptor().Fields()
	if field := connectFields.ByName(protoreflect.Name("client_version")); field == nil || field.Number() != 2 {
		t.Fatalf("ConnectRequest.client_version = %v, want field 2", field)
	}
	listenerFields := (&ListenerEvent{}).ProtoReflect().Descriptor().Fields()
	for name, number := range map[string]int32{"session": 1, "tunnel": 2, "connector": 3} {
		field := listenerFields.ByName(protoreflect.Name(name))
		if field == nil || int32(field.Number()) != number {
			t.Fatalf("ListenerEvent.%s field = %v, want number %d", name, field, number)
		}
	}
	sessionField := (&SessionState{}).ProtoReflect().Descriptor().Fields().ByName(protoreflect.Name("activation_deadline_unix"))
	if sessionField == nil || sessionField.Number() != 6 {
		t.Fatalf("SessionState.activation_deadline_unix = %v, want field 6", sessionField)
	}
	statusFields := (&StatusResponse{}).ProtoReflect().Descriptor().Fields()
	if field := statusFields.ByName(protoreflect.Name("bytes_total")); field == nil || field.Number() != 12 {
		t.Fatalf("StatusResponse.bytes_total = %v, want field 12", field)
	}
	if field := statusFields.ByName(protoreflect.Name("max_bytes_per_session")); field == nil || field.Number() != 13 {
		t.Fatalf("StatusResponse.max_bytes_per_session = %v, want field 13", field)
	}
	if field := statusFields.ByName(protoreflect.Name("listener_version")); field == nil || field.Number() != 14 {
		t.Fatalf("StatusResponse.listener_version = %v, want field 14", field)
	}
	connectorInfoFields := (&ConnectorInfo{}).ProtoReflect().Descriptor().Fields()
	if field := connectorInfoFields.ByName(protoreflect.Name("client_version")); field == nil || field.Number() != 4 {
		t.Fatalf("ConnectorInfo.client_version = %v, want field 4", field)
	}
	connectorStateFields := (&ConnectorState{}).ProtoReflect().Descriptor().Fields()
	if field := connectorStateFields.ByName(protoreflect.Name("client_version")); field == nil || field.Number() != 6 {
		t.Fatalf("ConnectorState.client_version = %v, want field 6", field)
	}
}
