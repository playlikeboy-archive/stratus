package gateway

// Register adds a service after New, such as a second API of a service
// already registered (DynamoDB Streams beside DynamoDB). It must be called
// before the gateway serves requests.
func (g *Gateway) Register(s Service) {
	g.services = append(g.services, s)
}
