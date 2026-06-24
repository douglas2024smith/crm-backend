// server.js — CRM Backend: Real-time Visitor Tracking + Live Location

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" }, // In production, restrict this to your actual site domain
});

// In-memory store of currently active visitors
// Structure: { socketId: { ip, country, city, region, isp, page, joinedAt } }
const activeVisitors = {};

// Helper: Get visitor's real IP (handles proxies/load balancers)
function getClientIp(req) {
  const forwarded = req.headers["x-forwarded-for"];
  if (forwarded) {
    return forwarded.split(",")[0].trim();
  }
  return req.socket.remoteAddress;
}

// Helper: Look up geolocation for an IP using a free API (ip-api.com)
async function getGeoLocation(ip) {
  try {
    // ip-api.com free tier: 45 requests/minute, no API key needed
    const res = await fetch(`http://ip-api.com/json/${ip}?fields=status,country,countryCode,region,regionName,city,isp,org,lat,lon`);
    const data = await res.json();
    if (data.status === "success") {
      return {
        country: data.country || "Unknown",
        countryCode: data.countryCode || "",
        region: data.regionName || "",
        city: data.city || "Unknown",
        isp: data.isp || "Unknown",
        org: data.org || "",
        lat: data.lat,
        lon: data.lon,
      };
    }
  } catch (err) {
    console.error("Geo lookup failed:", err.message);
  }
  return { country: "Unknown", city: "Unknown", isp: "Unknown" };
}

// REST endpoint: visitor "pings" this when they land on the page
// This registers them and returns their location (used by the tracking snippet)
app.post("/api/visitor/register", async (req, res) => {
  const ip = getClientIp(req);
  const { page, socketId } = req.body;

  const geo = await getGeoLocation(ip);

  if (socketId && activeVisitors[socketId]) {
    activeVisitors[socketId] = {
      ...activeVisitors[socketId],
      ip,
      ...geo,
      page,
      lastSeen: Date.now(),
    };
    io.emit("visitors:update", Object.values(activeVisitors));
  }

  res.json({ success: true, ip, geo });
});

// Socket.io: handles real-time connection lifecycle
io.on("connection", (socket) => {
  console.log("New visitor socket connected:", socket.id);

  // Visitor's tracking script announces itself
  socket.on("visitor:join", async (data) => {
    const ip = socket.handshake.headers["x-forwarded-for"]?.split(",")[0]?.trim()
      || socket.handshake.address;

    const geo = await getGeoLocation(ip);

    activeVisitors[socket.id] = {
      socketId: socket.id,
      ip,
      ...geo,
      page: data?.page || "/",
      joinedAt: Date.now(),
      lastSeen: Date.now(),
    };

    // Notify all admin dashboards of the updated visitor list
    io.emit("visitors:update", Object.values(activeVisitors));
  });

  // Heartbeat to keep "last seen" fresh
  socket.on("visitor:heartbeat", () => {
    if (activeVisitors[socket.id]) {
      activeVisitors[socket.id].lastSeen = Date.now();
    }
  });

  // Admin dashboard requests current snapshot
  socket.on("admin:requestVisitors", () => {
    socket.emit("visitors:update", Object.values(activeVisitors));
  });

  socket.on("disconnect", () => {
    delete activeVisitors[socket.id];
    io.emit("visitors:update", Object.values(activeVisitors));
    console.log("Visitor disconnected:", socket.id);
  });
});

// Clean up stale visitors every 30s (in case disconnect event was missed)
setInterval(() => {
  const now = Date.now();
  let changed = false;
  for (const id in activeVisitors) {
    if (now - activeVisitors[id].lastSeen > 60000) { // 60s timeout
      delete activeVisitors[id];
      changed = true;
    }
  }
  if (changed) {
    io.emit("visitors:update", Object.values(activeVisitors));
  }
}, 30000);

app.get("/", (req, res) => {
  res.send("CRM Backend is running.");
});

const PORT = process.env.PORT || 4000;
server.listen(PORT, () => {
  console.log(`CRM backend listening on port ${PORT}`);
});
