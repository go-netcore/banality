package banality_test

import (
	"fmt"

	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/banality"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/ginject"
)

func ExampleAddDefaultServer() {
	services := core.New[*ginject.ServiceCollection]()
	services.AddTransient(core.TypeOf[logging.ILogger](), core.TypeOf[*logging.Logger]())
	banality.AddDefaultServer(services)

	provider := services.BuildServiceProvider(nil)
	instance := ginject.GetRequiredService[server.IServer](provider)
	fmt.Printf("server ready: %T\n", instance)

	// Output:
	// server ready: *banality.Server
}
