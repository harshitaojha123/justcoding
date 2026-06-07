/**
 * Security Configuration Module
 * Centralizes all security-related middleware and configurations
 */
import helmet from 'helmet';
import cookieParser from 'cookie-parser';

// CORS Configuration
const FRONTEND_URL = process.env.FRONTEND_URL || "https://just-coding-theta.vercel.app";

const allowedOrigins = [
  "http://localhost:5173",
  "http://localhost:3000",
  "http://localhost:5174",
  FRONTEND_URL
];

const corsOptions = {
  origin: function (origin, callback) {
    console.log("Origin:", origin);

    // Allow all localhost frontend requests
    if (!origin) return callback(null, true);

    callback(null, true);
  },

  credentials: true,
  methods: ['GET', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS'],
  allowedHeaders: ['Content-Type', 'Authorization', 'X-Requested-With'],
  exposedHeaders: ['X-RateLimit-Limit', 'X-RateLimit-Remaining', 'X-RateLimit-Reset'],
  maxAge: 86400
};

// Socket.IO CORS Configuration
const socketCorsOptions = {
  origin: allowedOrigins,
  methods: ["GET", "POST"],
  credentials: true
};

// Helmet Configuration for Security Headers
const helmetOptions = {
  contentSecurityPolicy: {
    directives: {
      defaultSrc: ["'self'"],
      scriptSrc: ["'self'", "'unsafe-inline'"],
      styleSrc: ["'self'", "'unsafe-inline'"],
      imgSrc: ["'self'", "data:", "https:"],
      connectSrc: ["'self'", ...allowedOrigins, "https://emkc.org", "https://openrouter.ai"],
      fontSrc: ["'self'", "https:", "data:"],
      objectSrc: ["'none'"],
      mediaSrc: ["'self'"],
      frameSrc: ["'none'"],
    },
  },
  crossOriginEmbedderPolicy: false, // Disable for API compatibility
  crossOriginResourcePolicy: { policy: "cross-origin" },
  dnsPrefetchControl: { allow: false },
  frameguard: { action: "deny" },
  hidePoweredBy: true,
  hsts: {
    maxAge: 31536000, // 1 year
    includeSubDomains: true,
    preload: true
  },
  ieNoOpen: true,
  noSniff: true,
  originAgentCluster: true,
  permittedCrossDomainPolicies: { permittedPolicies: "none" },
  referrerPolicy: { policy: "strict-origin-when-cross-origin" },
  xssFilter: true
};

// Request Size Limits
const requestLimits = {
  json: '50kb',
  urlencoded: '50kb'
};

// HPP (HTTP Parameter Pollution) whitelist
const hppWhitelist = [
  'limit',
  'timeframe',
  'language',
  'page'
];

/**
 * Apply all security middleware to Express app
 * @param {Object} app - Express application instance
 */
function applySecurityMiddleware(app, cors, express) {
  // Helmet for security headers
  app.use(helmet(helmetOptions));
  
  // CORS configuration
  app.use(cors(corsOptions));
  
  // Cookie parser to populate `req.cookies` (used by auth middleware)
  app.use(cookieParser());
  
  // Request size limiting
  app.use(express.json({ limit: requestLimits.json }));
  app.use(express.urlencoded({ extended: true, limit: requestLimits.urlencoded }));
  
  // Disable X-Powered-By header (redundant with helmet but explicit)
  app.disable('x-powered-by');
  
  // Trust proxy for proper IP detection behind reverse proxies
  app.set('trust proxy', 1);
}

export {
  corsOptions,
  socketCorsOptions,
  helmetOptions,
  requestLimits,
  hppWhitelist,
  allowedOrigins,
  applySecurityMiddleware
};
