//go:build !pbsnext_fault_injection

package graphql

func t07DropResponse(body, data []byte) bool {
	return false
}
