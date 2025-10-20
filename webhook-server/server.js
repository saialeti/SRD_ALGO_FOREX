// Load environment variables from parent directory
require('dotenv').config({ path: '../.env' });

const express = require('express');
const cors = require('cors');
const axios = require('axios');

const app = express();
const PORT = process.env.PORT || 3001;

// Load environment variables
const DISCORD_WEBHOOK_URL = process.env.DISCORD_WEBHOOK_URL;
const TRADING_BOT_URL = process.env.TRADING_BOT_URL || 'http://localhost:3000/trade';

// Check if required environment variables are set
if (!DISCORD_WEBHOOK_URL) {
  console.error('❌ DISCORD_WEBHOOK_URL environment variable is not set!');
  process.exit(1);
}

// Middleware
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// Webhook endpoint
app.post('/webhook', async (req, res) => {
  console.log('✅ Webhook received!');
  console.log('📩 Headers:', req.headers);
  console.log('📦 Body:', JSON.stringify(req.body, null, 2));

  try {
    // Send to trading bot
    const tradingBotResponse = await axios.post(TRADING_BOT_URL, req.body, {
      timeout: 30000, // 30 seconds timeout
      headers: {
        'Content-Type': 'application/json'
      }
    });
    console.log('✅ Order Placed:', tradingBotResponse.status);

    // Send to Discord
    const discordResponse = await axios.post(DISCORD_WEBHOOK_URL, req.body, {
      timeout: 10000, // 10 seconds timeout
      headers: {
        'Content-Type': 'application/json'
      }
    });
    console.log('✅ Sent to Discord:', discordResponse.status);

    res.status(200).json({
      message: 'Forwarded to all services!',
      tradingBot: tradingBotResponse.status,
      discord: discordResponse.status,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    console.error('❌ Error sending to services:', error.response?.data || error.message);
    res.status(500).json({
      error: 'Error forwarding to services',
      details: error.response?.data || error.message,
      timestamp: new Date().toISOString()
    });
  }
});

// Health check endpoint
app.get('/', (req, res) => {
  res.status(200).json({
    message: 'Webhook server is running!',
    timestamp: new Date().toISOString(),
    environment: {
      port: PORT,
      discordConfigured: !!DISCORD_WEBHOOK_URL,
      tradingBotUrl: TRADING_BOT_URL
    }
  });
});

// Start server
app.listen(PORT, '0.0.0.0', () => {
  console.log(`🚀 Webhook server running on port ${PORT}`);
  console.log(`📡 Discord Webhook URL: ${DISCORD_WEBHOOK_URL ? '✅ Configured' : '❌ Not configured'}`);
  console.log(`🤖 Trading Bot URL: ${TRADING_BOT_URL}`);
});
