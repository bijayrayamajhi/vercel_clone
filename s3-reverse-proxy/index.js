require("dotenv").config();
const express = require("express");
const httpProxy = require("http-proxy");
const prisma = require("./prisma"); // adjust path if needed

const app = express();

const BASE_PATH = process.env.BASE_PATH;
const PORT = process.env.PORT || 8000;

const proxy = httpProxy.createProxy();

// Reverse proxy handler
app.use(async (req, res) => {
  try {
    const hostname = req.hostname;
    const subdomain = hostname.split(".")[0];

    // Fetch project based on subdomain
    const project = await prisma.project.findUnique({
      where: { subdomain },
    });

    if (!project) {
      return res.status(404).send("Project not found");
    }

    const resolvesTo = `${BASE_PATH}/${project.id}`;

    return proxy.web(req, res, {
      target: resolvesTo,
      changeOrigin: true,
    });
  } catch (err) {
    console.error("Proxy error:", err);
    return res.status(500).send("Internal Server Error");
  }
});

// For root path fix (index.html auto serve)
proxy.on("proxyReq", (proxyReq, req, res) => {
  if (req.url === "/") {
    proxyReq.path += "index.html";
  }
});

// Start server
app.listen(PORT, () => {
  console.log(`Reverse proxy running at port ${PORT}`);
});
