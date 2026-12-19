package main

import (
	"path"
	"strings"

	"github.com/gofiber/fiber/v2"
	fiberbasicauth "github.com/gofiber/fiber/v2/middleware/basicauth"
	"github.com/mritd/logger"
)

func routerAuth(user, passwd string, router fiber.Router, urlPrefix string) {
	if user == "" && passwd == "" {
		logger.Info("Bark Server Has No Basic Auth.")
		return
	}

	logger.Info("Bark Server Has Basic Auth Enabled.")
	authFreeRouters := []string{"/ping", "/register", "/healthz"}
	basicAuth := fiberbasicauth.New(fiberbasicauth.Config{
		Users: map[string]string{user: passwd},
		Realm: "Coffee Time",
		Unauthorized: func(c *fiber.Ctx) error {
			reqPath := path.Clean("/" + c.Path())
			for _, item := range authFreeRouters {
				if reqPath == path.Clean(path.Join(urlPrefix, item)) {
					return c.Next()
				}
			}
			// topic routes carry their own Bearer auth; segment-boundary exempt
			topicPrefix := path.Clean(path.Join(urlPrefix, "/topic")) + "/"
			if strings.HasPrefix(reqPath, topicPrefix) {
				return c.Next()
			}
			return c.Status(418).SendString("I'm a teapot")
		},
	})

	router.Use("/+", basicAuth)
}
