package socketset2

import "fmt"

// FencePrevious reserves the recorded addresses of earlier children without
// claiming their descriptors. Each record stays fenced until its process birth
// is observed to be gone.
func (registry *Registry) FencePrevious(bindings []Binding) error {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return ErrClosed
	}

	addresses := make(map[string]bool, len(bindings))
	leases := make(map[uint64]bool, len(bindings))
	for _, binding := range bindings {
		address, err := loopback(binding.Address)
		if err != nil || address.Port() == 0 || address.String() != binding.Address {
			return fmt.Errorf("prior lease %d has an invalid endpoint", binding.Owner.Lease)
		}
		owner := binding.Owner
		if !owner.Service.Valid() || owner.Lease == 0 || owner.Generation == 0 {
			return fmt.Errorf("prior lease %d has incomplete ownership", owner.Lease)
		}
		if addresses[binding.Address] || registry.byAddr[binding.Address] != 0 {
			return fmt.Errorf("prior address %s has multiple owners", binding.Address)
		}
		if leases[owner.Lease] || registry.byLease[owner.Lease] != nil {
			return fmt.Errorf("prior lease %d is already registered", owner.Lease)
		}
		addresses[binding.Address] = true
		leases[owner.Lease] = true
	}
	for _, binding := range bindings {
		registry.byLease[binding.Owner.Lease] = &entry{binding: binding}
		registry.byAddr[binding.Address] = binding.Owner.Lease
	}
	return nil
}
