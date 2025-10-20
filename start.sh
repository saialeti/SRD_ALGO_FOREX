#!/bin/bash

echo "🚀 Trading System Quick Start Script"
echo "===================================="

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo "❌ Docker is not installed. Please install Docker first."
    exit 1
fi

# Check if Docker Compose is installed
if ! command -v docker-compose &> /dev/null; then
    echo "❌ Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi

# Check if .env file exists
if [ ! -f .env ]; then
    echo "❌ .env file not found!"
    echo "📝 Please make sure .env file exists with your credentials."
    exit 1
fi

echo "📋 Environment file found ✅"

# Check if Docker daemon is running
if ! docker info >/dev/null 2>&1; then
    echo "❌ Docker daemon is not running. Please start Docker first."
    exit 1
fi

echo "🐳 Docker is running ✅"

# Create data directory if it doesn't exist
mkdir -p data
echo "📂 Data directory ready ✅"

echo ""
echo "🔨 Building Docker images..."
docker-compose build

if [ $? -eq 0 ]; then
    echo "✅ Docker images built successfully"
else
    echo "❌ Failed to build Docker images"
    exit 1
fi

echo ""
echo "🚀 Starting services..."
docker-compose up -d

if [ $? -eq 0 ]; then
    echo "✅ Services started successfully"
else
    echo "❌ Failed to start services"
    exit 1
fi

echo ""
echo "⏳ Waiting for services to start..."
sleep 15

echo ""
echo "🧪 Testing services..."

# Test webhook server
echo "Testing webhook server..."
if curl -f -s http://localhost:3001/ > /dev/null; then
    echo "✅ Webhook server is running (Port 3001)"
else
    echo "❌ Webhook server is not responding"
fi

# Test trading bot
echo "Testing trading bot..."
if curl -f -s http://localhost:3000/ > /dev/null; then
    echo "✅ Trading bot is running (Port 3000)"
else
    echo "❌ Trading bot is not responding"
fi

echo ""
echo "🎉 Trading System Started!"
echo "========================="
echo "📡 Webhook Server: http://localhost:3001"
echo "🤖 Trading Bot: http://localhost:3000"
echo "🗃️  Database: SQLite in ./data/ directory"
echo ""
echo "📋 Useful Commands:"
echo "  docker-compose logs -f              - View all logs"
echo "  docker-compose logs -f webhook-server  - View webhook logs"
echo "  docker-compose logs -f trading-bot     - View bot logs"
echo "  docker-compose ps                   - Check service status"
echo "  docker-compose down                 - Stop all services"
echo ""
echo "📊 Current Status:"
docker-compose ps

echo ""
echo "🎯 System is ready for trading signals!"
