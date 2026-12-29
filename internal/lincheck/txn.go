package lincheck

import (
	"fmt"

	"github.com/anishathalye/porcupine"
)

// TxnKeys is how many keys the transaction model covers.
const TxnKeys = 3

// Vector is the value of every key; "" means absent.
type Vector [TxnKeys]string

// TxnInput is a multi-key operation: if every key in Expect has the given
// value, the keys in Write are set. With both empty it is a snapshot read.
type TxnInput struct {
	Expect map[int]string
	Write  map[int]string
}

// TxnOutput is the response: whether the conditions held, and every key's
// value right after the operation.
type TxnOutput struct {
	Succeeded bool
	Values    Vector
	Unknown   bool
}

// TxnModel checks multi-key operations. Unlike Model it cannot be split by
// key: the point is that all keys change, and are read, at one instant.
var TxnModel = porcupine.Model{
	Init: func() any { return Vector{} },
	Step: func(st, in, out any) (bool, any) {
		s, i, o := st.(Vector), in.(TxnInput), out.(TxnOutput)
		holds := true
		for k, v := range i.Expect {
			holds = holds && s[k] == v
		}
		if holds {
			for k, v := range i.Write {
				s[k] = v
			}
		}
		return o.Unknown || (o.Succeeded == holds && o.Values == s), s
	},
	DescribeOperation: func(in, out any) string {
		i, o := in.(TxnInput), out.(TxnOutput)
		if o.Unknown {
			return fmt.Sprintf("if %v then %v -> ?", i.Expect, i.Write)
		}
		return fmt.Sprintf("if %v then %v -> %v %q", i.Expect, i.Write, o.Succeeded, o.Values)
	},
}
