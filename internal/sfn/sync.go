package sfn

import "context"

// startSyncExecution runs an execution of an EXPRESS machine to its end and
// returns it. Like a synchronous Express execution in AWS, it is not listed
// or described afterwards. If the caller goes away first, it is stopped.
func (s *Service) startSyncExecution(ctx context.Context, machineARN, name, input string) (execView, error) {
	if input == "" {
		input = "{}"
	}
	parsed, err := decodeJSON(input)
	if err != nil {
		return execView{}, errInvalidInput(err.Error())
	}
	if _, err := s.parseTarget(machineARN); err != nil {
		return execView{}, err
	}
	if name != "" {
		if err := validateMachineName(name); err != nil {
			return execView{}, err
		}
	} else {
		name = newName()
	}
	s.mu.Lock()
	st, err := s.resolveStartLocked(machineARN)
	if err != nil {
		s.mu.Unlock()
		return execView{}, err
	}
	m, machineName := st.m, st.m.name
	if m.typ != typeExpress {
		s.mu.Unlock()
		return execView{}, errTypeNotSupported("This operation is only supported for EXPRESS state machines.")
	}
	if err := s.checkIntegrationsLocked(m); err != nil {
		s.mu.Unlock()
		return execView{}, err
	}
	arn := s.identity.ARN("states", "express:"+machineName+":"+name+":"+newName())
	e := s.newExecutionLocked(m, arn, name, input, parsed)
	e.express = true
	e.setStartedFromLocked(st)
	go e.run()
	s.mu.Unlock()

	select {
	case <-e.done:
	case <-ctx.Done():
		s.mu.Lock()
		if e.status == statusRunning {
			e.closeLocked(statusAborted, "", "States.Aborted", "The caller of StartSyncExecution went away.")
			e.cancel()
		}
		s.mu.Unlock()
		<-e.done
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v := e.viewLocked()
	delete(s.executions, arn)
	return v, nil
}
