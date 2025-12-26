const cluster = require('cluster');
const numCPUs = require('os').cpus().length; // Get number of CPU cores
const https = require("https");
const express = require('express');
global.fetch = require("node-fetch");
const ccxt = require('ccxt');
const cors = require('cors');
const fs = require("fs");
const path = require("path");
const CryptoJS = require('crypto-js');
const multer = require('multer');
const axios = require('axios');
const { db, initializeDatabase } = require('./src/dbInit');
const Login = require('./src/Login');
const { Register, Payment } = require('./src/Register');
const Count = require('./src/Count');
const Referral = require('./src/Referral.js');
const ReferralCount = require('./src/ReferralCount.js');
const { Withdraw, getWithdrawalHistory } = require('./src/Withdraw.js');
const ChangeAPI = require('./src/ChangeAPI.js');
const calculatePnL = require('./src/calculatePnL.js');
const Delete = require('./src/Delete.js');
const RefundTime = require('./src/RefundTime.js');
const { Refund, getRefundHistory } = require('./src/Refund.js');
const { moveFrozenBonus } = require('./src/moveFrozenBonus');
const ExpiryDate = require('./src/ExpiryDate.js');
const ChangeEmail = require('./src/ChangeEmail.js');
const Feedback = require('./src/Feedback.js');
const Image = require('./src/Image.js');
const { getUserInfo } = require('./src/getUserInfo.js');
const RecentFeedback = require('./src/RecentFeedback.js');
const addToGroup = require('./src/Add2Group.js');
const { fetchAllExpiries } = require('./src/fetchAllExpires.js');
const Balances = require('./src/Balances.js');
const EARank = require('./src/RANK/EARank.js');
const TARank = require('./src/RANK/TARank.js');
const Series = require('./src/Series.js');
const OHLCV = require('./src/OHLCV.js');
const Spread = require('./src/Spread.js');
const HedgeRatio = require('./src/HedgeRatio.js');
const countZeroCrossings = require('./src/Zero.js');
const Profit = require('./src/Profit.js');
require('dotenv').config();

// Initialize exchanges
const exchanges = {
  binance: new ccxt.binance({
    timeout: 5 * 60 * 1000,
    options: {
      warnOnFetchOpenOrdersWithoutSymbol: false,
      recvWindow: 60 * 1000,
    },
  }),
  bybit: new ccxt.bybit({ timeout: 5 * 60 * 1000 }),
  hyperliquid: new ccxt.hyperliquid({ timeout: 5 * 60 * 1000 }),
  kucoin: new ccxt.kucoin({ timeout: 5 * 60 * 1000 }),
  okx: new ccxt.okx({ timeout: 5 * 60 * 1000 }),
  bitfinex: new ccxt.bitfinex({ timeout: 5 * 60 * 1000 }),
  bitget: new ccxt.bitget({ timeout: 5 * 60 * 1000 }),
  gateio: new ccxt.gateio({ timeout: 5 * 60 * 1000 }),
};

if (cluster.isMaster) {

  // Run the 24/7 tasks only in the master process
  const run24_7 = async () => {
    try {
      await moveFrozenBonus();
      // await fetchAllExpiries();
    } catch (error) {
      console.error(`Master ${process.pid} - Error in run24_7:`, error);
    }
  };

  // Start the interval for 24/7 tasks
  setInterval(run24_7, 1000);
  run24_7(); // Run immediately on startup

  // Fork workers equal to the number of CPU cores
  for (let i = 0; i < numCPUs; i++) {
    cluster.fork();
  }

  // Handle worker exit and restart a new one
  cluster.on('exit', (worker, code, signal) => {
    // console.log(`Worker ${worker.process.pid} died with code ${code}, signal ${signal}`);
    // console.log('Starting a new worker');
    cluster.fork();
  });
} else {
  // Worker process code
  const app = express();
  const PORT = process.env.PORT || 22222;
  app.use(cors());
  app.use(express.json());
  app.use(express.urlencoded({ extended: true }));

  // Multer setup for file uploads
  const storage = multer.memoryStorage();
  const upload = multer({
    storage,
    limits: { fileSize: 5 * 1024 * 1024 }, // 5MB limit
    fileFilter: (req, file, cb) => {
      const allowedTypes = ['image/jpeg', 'image/png', 'image/gif'];
      if (allowedTypes.includes(file.mimetype)) {
        cb(null, true);
      } else {
        cb(new Error('Invalid file type'));
      }
    }
  });

  const SECRET_KEY = process.env.SECRET_KEY;
  if (!SECRET_KEY) {
    console.error(`Worker ${process.pid} - SECRET_KEY is not defined in environment variables`);
    process.exit(1);
  }

  const decryptEndpoint = (req, res, next) => {
    try {
      const encryptedPath = decodeURIComponent(req.path.slice(1));
      const decryptedBytes = CryptoJS.AES.decrypt(encryptedPath, SECRET_KEY);
      const decryptedPath = decryptedBytes.toString(CryptoJS.enc.Utf8);
      if (!decryptedPath) throw new Error('Invalid endpoint');
      req.decryptedPath = decryptedPath;
      next();
    } catch (error) {
      console.error(`Worker ${process.pid} - Endpoint decryption error:`, error);
      res.status(400).json({ error: 'Invalid encrypted endpoint' });
    }
  };

  const decryptQueryParams = (req, res, next) => {
    try {
      if (!req.query || typeof req.query !== 'object') {
        throw new Error('No query parameters provided');
      }

      req.decrypted = {};
      
      for (const key in req.query) {
        if (Object.prototype.hasOwnProperty.call(req.query, key)) {
          const encryptedValue = req.query[key];
          
          if (!encryptedValue || typeof encryptedValue !== 'string') {
            req.decrypted[key] = encryptedValue;
            continue;
          }

          try {
            const bytes = CryptoJS.AES.decrypt(encryptedValue, SECRET_KEY);
            const decrypted = bytes.toString(CryptoJS.enc.Utf8);
            
            if (!decrypted) {
              req.decrypted[key] = null;
              continue;
            }

            try {
              req.decrypted[key] = JSON.parse(decrypted);
            } catch {
              req.decrypted[key] = decrypted;
            }
          } catch (decryptionError) {
            console.warn(`Worker ${process.pid} - Decryption failed for key ${key}:`, decryptionError.message);
            req.decrypted[key] = null;
          }
        }
      }
      
      next();
    } catch (error) {
      console.error(`Worker ${process.pid} - Query decryption error:`, error.message);
      res.status(400).json({ 
        success: false,
        error: 'Invalid encrypted parameters',
        message: error.message 
      });
    }
  };

  app.use(decryptEndpoint);
  app.use(decryptQueryParams);

  const binance = new ccxt.binance({ 
    timeout: 60 * 60 * 1000, 
    recvWindow: 5000,
    enableRateLimit: true,
  });
  const bybit = new ccxt.bybit({
    timeout: 5 * 60 * 1000,
    recvWindow: 5000,
    enableRateLimit: true,
  });

  const mockAuth = (req, res, next) => {
    if (!req.decrypted.email) return res.status(401).json({ success: false, error: 'Unauthorized: Email required' });
    req.user = { id: req.decrypted.email };
    next();
  };

  const routeHandlers = {
  '/count': async (req, res) => {
    try {
      const count = await Count();
      res.json(count);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Count data:`, error);
      res.status(500).json({ error: 'Error fetching Count data' });
    }
  },
  '/recent-feedback': async (req, res) => {
    try {
      const recent = await RecentFeedback();
      res.json(recent);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Recent feedback:`, error);
      res.status(500).json({ error: 'Error fetching Recent feedback' });
    }
  },
  '/register': async (req, res) => {
    const { name, email, password, confirmPassword, friendReferralCode = null } = req.decrypted;
    try {
      const result = await Register(name, email, password, confirmPassword, friendReferralCode);
      res.json(result);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Register data:`, error.message);
      res.status(500).json({ success: false, error: error.message || 'Error processing registration' });
    }
  },
  '/login': async (req, res) => {
    const { email, password } = req.decrypted;
    try {
      const login = await Login(email, password);
      res.json(login);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Login data:`, error);
      res.status(500).json({ error: 'Error fetching Login data' });
    }
  },
  '/referral': async (req, res) => {
    const { email } = req.decrypted;
    try {
      const referral = await Referral(email);
      res.json(referral);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Referral data:`, error);
      res.status(500).json({ error: 'Error fetching Referral data' });
    }
  },
  '/referralinfo': async (req, res) => {
    const { code } = req.decrypted;
    try {
      const info = await ReferralCount(code);
      res.json(info);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Referral data:`, error);
      res.status(500).json({ error: 'Error fetching Referral data' });
    }
  },
  '/feedback': async (req, res) => {
    const { code, star, message, email, name } = req.decrypted;
    try {
      if (!email || !code) {
        return res.status(400).json({ error: 'Email and referral code are required' });
      }
      const verifyUserCredentials = (email, referral_code) => {
        return new Promise((resolve, reject) => {
          const query = `
            SELECT id 
            FROM users 
            WHERE email = ? AND referral_code = ?
          `;
          db.get(query, [email, referral_code], (err, row) => {
            if (err) reject(err);
            else resolve(row);
          });
        });
      };
      const user = await verifyUserCredentials(email, code);
      if (!user) {
        return res.status(400).json({ error: 'Invalid email or referral code' });
      }
      await Feedback(code, star, message, email, name);
      const feedback = {
        user_id: user.id,
        email,
        referral_code: code,
        star,
        message,
        name,
        created_at: new Date().toISOString()
      };
      res.json({ message: 'Feedback submitted successfully', feedback });
    } catch (error) {
      console.error(`Worker ${process.pid} - Error processing feedback:`, error);
      res.status(500).json({ error: 'Internal server error' });
    }
  },
  '/withdraw': async (req, res) => {
    const { code, type, address, amount, email } = req.decrypted;
    try {
      const withdraw = await Withdraw(code, type, address, amount, email, "Withdraw");
      if (withdraw.success) {
        const Telegram = require('./src/Telegram.js');
        await Telegram(email, code, type, address, amount, "Withdraw");
      }
      res.json(withdraw);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Withdrawal data:`, error);
      res.status(500).json({ error: 'Error fetching Withdrawal data' });
    }
  },
  '/refund': async (req, res) => {
    const { code, type, address, email } = req.decrypted;
    try {
      const refund = await Refund(code, email);
      if (refund.success) {
        await new Promise((resolve, reject) => {
          db.run('UPDATE users SET user_type = NULL WHERE email = ?', [email], (err) => {
            if (err) reject(err);
            else resolve();
          });
        });
        const Telegram = require('./src/Telegram.js');
        await Telegram(email, code, type, address, refund.refundAmount, "REFUND");
      }
      res.json(refund);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error processing refund:`, error);
      res.status(500).json({ error: 'Error processing refund' });
    }
  },
  '/refund-history': async (req, res) => {
    const { code } = req.decrypted;
    try {
      const history = await getRefundHistory(code);
      res.json(history);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Refund history:`, error);
      res.status(500).json({ error: 'Error fetching Refund history' });
    }
  },
  '/withdraw-history': async (req, res) => {
    const { code } = req.decrypted;
    try {
      const history = await getWithdrawalHistory(code);
      res.json(history);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching Withdrawal history:`, error);
      res.status(500).json({ error: 'Error fetching Withdrawal history' });
    }
  },
  '/change-email': async (req, res) => {
    const { oldEmail, password, newEmail } = req.decrypted;
    try {
      const change = await ChangeEmail(oldEmail, password, newEmail);
      res.json(change);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error changing Email:`, error);
      res.status(500).json({ error: 'Error changing Email' });
    }
  },
  '/changeapi': async (req, res) => {
    const { oldAPI, oldSecret, newAPI, newSecret } = req.decrypted || {};
    if (!oldAPI || !oldSecret || !newAPI || !newSecret) {
      return res.status(400).json({ error: 'Missing required fields' });
    }
    try {
      const change = await ChangeAPI(oldAPI, oldSecret, newAPI, newSecret);
      res.json(change);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error changing API:`, error.message);
      res.status(500).json({ error: 'Failed to change API', details: error.message });
    }
  },
  '/username': async (req, res) => {
    const { email } = req.decrypted;
    try {
      const name = await getUserInfo(email);
      res.json(name);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching User name:`, error);
      res.status(500).json({ error: 'Error fetching User name' });
    }
  },
  '/refund-time': async (req, res) => {
    const { referralCode } = req.decrypted;
    if (!referralCode) return res.status(400).json({ error: 'referralCode is required' });
    try {
      const query = `SELECT network, txId FROM users WHERE referral_code = ?`;
      const result = await new Promise((resolve, reject) => {
        db.get(query, [referralCode], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      const time = await RefundTime("USDT", result.network, result.txId, referralCode);
      res.json(time);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching refund time:`, error);
      res.status(500).json({ error: 'Failed to fetch refund time' });
    }
  },
  '/referred-by': async (req, res) => {
    const { referralCode } = req.decrypted;
    if (!referralCode) {
      return res.status(400).json({ error: 'referralCode is required' });
    }
    try {
      const query = `
        SELECT u.name, i.image_data, i.mime_type
        FROM users u
        LEFT JOIN images i ON u.id = i.user_id
        WHERE u.referral_code = ?
        LIMIT 1
      `;
      const user = await new Promise((resolve, reject) => {
        db.get(query, [referralCode], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user) {
        return res.status(404).json({ error: 'No user found for the provided referralCode' });
      }
      let image = null;
      if (user.image_data && user.mime_type) {
        const base64Image = Buffer.from(user.image_data).toString('base64');
        image = `data:${user.mime_type};base64,${base64Image}`;
      }
      return res.json({
        name: user.name,
        image
      });
    } catch {
      return res.json({
        name: null,
        image: null
      });
    }
  },
  '/expiry-date': async (req, res) => {
    const { referralCode } = req.decrypted;
    if (!referralCode) return res.status(400).json({ error: 'referralCode is required' });
    try {
      const query = `SELECT network, txId FROM users WHERE referral_code = ?`;
      const result = await new Promise((resolve, reject) => {
        db.get(query, [referralCode], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!result) return res.status(404).json({ error: 'User not found for this referral code' });
      const time = await ExpiryDate("USDT", result.network, result.txId, referralCode);
      res.json(time);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching expiry date:`, error);
      res.status(500).json({ error: 'Failed to fetch expiry date' });
    }
  },
  '/delete-account': async (req, res) => {
    const { email } = req.decrypted;
    try {
      const remove = await Delete(email);
      res.json(remove);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error deleting account:`, error);
      res.status(500).json({ error: 'Error deleting account' });
    }
  },
  '/balances': async (req, res) => {
    const { email } = req.decrypted;
    if (!email) return res.status(400).json({ error: 'Email is required' });
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT api, secret, exchange, apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user) return res.status(404).json({ error: 'User not found', message: 'No user found with the provided email' });
      const userExchange = user.exchange ? user.exchange.toLowerCase() : '';
      try {
        const exchange = (userExchange === 'bybit' || userExchange === 'bb') ? bybit : binance;
        const { api, secret } = user;
        if (exchange && api && secret) {
          const balance = await Balances(exchange, api, secret);
          return res.json(balance);
        }
        return res.status(400).json({ error: 'Invalid exchange or credentials' });
      } catch {
        return res.json({ usdtBalance: 0, unrealizedPnL: 0, last24hPnL: 0 });
      }
    } catch {
      return res.json({ usdtBalance: 0, unrealizedPnL: 0, last24hPnL: 0 });
    }
  },
  '/add2group': async (req, res) => {
    try {
      if (!req.decrypted || !req.decrypted.username || !req.decrypted.email) {
        return res.status(400).json({ success: false, error: 'Username and email are required' });
      }
      const { username, email } = req.decrypted;
      db.get('SELECT * FROM users WHERE email = ?', [email], async (err, user) => {
        if (err) {
          console.error(`Worker ${process.pid} - Database error:`, err);
          return res.status(500).json({ success: false, error: 'Database error' });
        }
        if (!user) {
          return res.status(400).json({ success: false, error: 'Email not found' });
        }
        db.run('UPDATE users SET joined_group = 1 WHERE email = ?', [email], async (updateErr) => {
          if (updateErr) {
            console.error(`Worker ${process.pid} - Error updating joined_group:`, updateErr);
            return res.status(500).json({ success: false, error: 'Failed to update group status' });
          }
          const result = await addToGroup(username);
          if (result.success) {
            return res.json({ success: true });
          } else {
            return res.status(400).json({ success: false, error: result.error || 'Failed to add to group' });
          }
        });
      });
    } catch (error) {
      console.error(`Worker ${process.pid} - Error in /add2group:`, error);
      return res.status(500).json({ success: false, error: 'Internal server error' });
    }
  },
  '/joined_group': async (req, res) => {
    try {
      if (!req.decrypted || !req.decrypted.email) {
        return res.status(400).json({ success: false, error: 'Email is required' });
      }
      const { email } = req.decrypted;
      db.get('SELECT joined_group FROM users WHERE email = ?', [email], (err, user) => {
        if (err) {
          console.error(`Worker ${process.pid} - Database error:`, err);
          return res.status(500).json({ success: false, error: 'Database error' });
        }
        if (!user) {
          return res.status(400).json({ success: false, error: 'Email not found' });
        }
        return res.json({ success: true, joined_group: !!user.joined_group });
      });
    } catch (error) {
      console.error(`Worker ${process.pid} - Error in /joined_group:`, error);
      return res.status(500).json({ success: false, error: 'Internal server error' });
    }
  },
  '/verify-payment': async (req, res) => {
    const { email } = req.decrypted;
    if (!email || typeof email !== 'string') return res.status(400).json({ paymentSuccess: false, error: 'Valid email is required' });
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT payment FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user) return res.status(404).json({ paymentSuccess: false, error: 'User not found' });
      return res.status(200).json({ paymentSuccess: user.payment >= 0.00001 });
    } catch (error) {
      return res.status(500).json({ paymentSuccess: false });
    }
  },
  '/pnlhistory': async (req, res) => {
    const { platform } = req.decrypted;
    const exchange = (platform.toLowerCase() === "bb" || platform.toLowerCase() === "bybit") ? bybit : binance;
    try {
      const pnl = await calculatePnL(exchange);
      res.json(pnl);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching PNL history:`, error);
      res.status(500).json({ error: 'Error fetching PNL history' });
    }
  },
  '/leaderboard': async (req, res) => {
    try {
      const leaderboardQuery = `
        SELECT 
          r.referral_code,
          u.name,
          r.total_reward,
          r.frozen_bonus,
          r.withdrawable_amount,
          r.VIP1,
          COUNT(rb.referred_user_id) as referral_count,
          i.image_data,
          i.mime_type
        FROM rewards r
        LEFT JOIN users u ON r.referral_code = u.referral_code
        LEFT JOIN referral_bonuses rb ON r.referral_code = rb.referrer_code
        LEFT JOIN images i ON u.id = i.user_id
        GROUP BY r.referral_code, u.name, r.total_reward, r.frozen_bonus, r.withdrawable_amount, r.VIP1
        ORDER BY r.total_reward DESC
        LIMIT 100
      `;
      db.all(leaderboardQuery, [], (err, rows) => {
        if (err) {
          console.error(`Worker ${process.pid} - Error fetching leaderboard:`, err);
          return res.status(500).json({ error: 'Internal server error' });
        }
        const leaderboard = rows.map((row, index) => {
          let image = null;
          if (row.image_data && row.mime_type) {
            const base64Image = Buffer.from(row.image_data).toString('base64');
            image = `data:${row.mime_type};base64,${base64Image}`;
          }
          return {
            rank: index + 1,
            referral_code: row.referral_code || 'N/A',
            name: row.name || 'Anonymous',
            total_reward: parseFloat(row.total_reward || 0).toFixed(2),
            frozen_bonus: parseFloat(row.frozen_bonus || 0).toFixed(2),
            withdrawable_amount: parseFloat(row.withdrawable_amount || 0).toFixed(2),
            vip_level: row.VIP1 ? 'VIP1' : 'Standard',
            referral_count: row.referral_count || 0,
            image
          };
        });
        res.json({
          success: true,
          data: leaderboard,
          last_updated: new Date().toISOString()
        });
      });
    } catch (error) {
      console.error(`Worker ${process.pid} - Error in leaderboard route:`, error);
      res.status(500).json({ error: 'Internal server error' });
    }
  },
  '/payment': async (req, res) => {
    const { name, email, userType, coin, network, txId, exchange, api, secret } = req.decrypted;
    try {
      if (!name || !email || !userType || !coin || !network || !txId || !exchange || !api || !secret) {
        return res.status(400).json({ success: false, message: 'All fields are required', payment: 0 });
      }
      const payment = await Payment(name, email, coin, userType, network, txId, exchange, api, secret);
      res.json(payment);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error processing payment:`, error.message);
      res.status(500).json({ success: false, message: error.message || 'Error processing payment', payment: 0 });
    }
  },
  '/pa': async (req, res) => {
    const { email, exchange, symbol, entryTimeframe, higherTimeframe } = req.decrypted;
    if (!email || !exchange || !symbol || !entryTimeframe || !higherTimeframe) {
      return res.status(400).json({ error: 'Missing required query parameters: email, exchange, symbol, entryTimeframe, higherTimeframe' });
    }
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user || !user.apiLink) {
        return res.status(404).json({ error: 'User not found or no API link assigned' });
      }
      const response = await axios.get(`${user.apiLink}/pa`, {
        params: {
          exchange,
          symbol,
          entryTimeframe,
          higherTimeframe
        }
      });
      res.json(response.data);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching PA rank:`, error.message);
      res.status(500).json({ error: 'Error fetching PA rank', message: error.message });
    }
  },
  '/ta': async (req, res) => {
    const { email, exchange } = req.decrypted;
    if (!email || !exchange) {
      return res.status(400).json({ error: 'Missing required query parameters: email, exchange' });
    }
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      const result = await TARank(exchange);
      res.json(result);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching TA rank:`, error.message);
      res.status(500).json({ error: 'Error fetching TA rank', message: error.message });
    }
  },
  '/ea': async (req, res) => {
    const { email, exchange } = req.decrypted;
    if (!email || !exchange) {
      return res.status(400).json({ error: 'Missing required query parameters: email, exchange' });
    }
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!exchange) return res.status(400).json({ error: "Missing required query parameters: exchange" });

      const result = await EARank(exchange);
      res.json(result);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error fetching EA rank:`, error.message);
      res.status(500).json({ error: 'Error fetching EA rank', message: error.message });
    }
  },
  '/data': async (req, res) => {
    const { email, platform, firstCoin, secondCoin, timeframe, limit, entry } = req.decrypted;
    try {
      // Validate query parameters
    if (!platform || !firstCoin || !secondCoin || !timeframe) {
      return res.status(400).json({ error: 'Missing required query parameters: platform, firstCoin, secondCoin, or timeframe' });
    }

    // Convert entry to boolean
    const isEntry = entry === 'true';

    // Validate platform
    const normalizedPlatform = platform.toLowerCase();
    if (!exchanges[normalizedPlatform]) {
      return res.status(400).json({ error: `Invalid platform specified. Supported platforms: ${Object.keys(exchanges).join(', ')}` });
    }

    // Validate limit
    const parsedLimit = parseInt(limit, 10);
    if (isNaN(parsedLimit) || parsedLimit <= 0) {
      return res.status(400).json({ error: 'Limit must be a positive integer' });
    }

    const exchange = exchanges[normalizedPlatform];

    // Handle exchange-specific symbol formats
    let symbol1, symbol2, effectiveLimit = parsedLimit;
    if (normalizedPlatform === 'hyperliquid') {
      symbol1 = `${firstCoin.toUpperCase()}/USDC:USDC`;
      symbol2 = `${secondCoin.toUpperCase()}/USDC:USDC`;
      if (timeframe === '1d') {
        effectiveLimit = 365; // Override for daily timeframe
      }
    } else if (['bitfinex'].includes(normalizedPlatform)) {
      symbol1 = `${firstCoin.toUpperCase()}/USDT`;
      symbol2 = `${secondCoin.toUpperCase()}/USDT`;
    } else {
      symbol1 = `${firstCoin.toUpperCase()}/USDT`;
      symbol2 = `${secondCoin.toUpperCase()}/USDT`;
    }

    try {
      // Fetch series data
      const series1 = await Series(exchange, symbol1, timeframe, effectiveLimit);
      const series2 = await Series(exchange, symbol2, timeframe, effectiveLimit);

      const ohlcv1 = await OHLCV(exchange, symbol1, timeframe, effectiveLimit)
      const ohlcv2 = await OHLCV(exchange, symbol2, timeframe, effectiveLimit)

      // Validate series length for entry=true
      if (isEntry && (series1.length < 730 || series2.length < 730)) {
        return res.status(400).json({ error: 'Series must have at least 730 elements when entry is true' });
      }

      // Calculate spread, hedge ratio, zero crossings, and profit
      const spread = await Spread(series1, series2, isEntry);
      const hedgeRatio = HedgeRatio(series1, series2, isEntry);
      const zeroCount = countZeroCrossings(spread);
      const profit = Profit(spread, series1, series2, isEntry);

      res.json({ series1 : ohlcv1, series2 : ohlcv2, spread, hedgeRatio, profit, zeroCount });
    } catch (dataError) {
      console.error('Data processing error:', dataError.message);
      res.status(500).json({ error: `Failed to process market data: ${dataError.message}` });
    }
    } catch (error) {
      console.error(`Worker ${process.pid} - Error analysis:`, error.message);
      res.status(500).json({ error: 'Error analysis', message: error.message });
    }
  },
  '/order': async (req, res) => {
    const { email, platform, symbol, mode, type, side, price, amount, leverage } = req.decrypted;
    if (!email || !platform || !symbol || !mode || !type || !side || !price || !amount || !leverage) {
      return res.status(400).json({ error: 'Missing required query parameters: email, platform, symbol, mode, type, side, price, amount, leverage' });
    }
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT api, secret, apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user || !user.apiLink || !user.api || !user.secret) {
        return res.status(404).json({ error: 'User not found or missing API credentials' });
      }
      const response = await axios.get(`${user.apiLink}/order`, {
        params: {
          platform,
          symbol,
          mode,
          type,
          side,
          price,
          amount,
          leverage,
          api: user.api,
          secret: user.secret
        }
      });
      res.json(response.data);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error creating order:`, error.message);
      res.status(500).json({ error: 'Error creating order', message: error.message });
    }
  },
  '/tpsl': async (req, res) => {
    const { email, platform, symbol, tpPrice, slPrice } = req.decrypted;
    if (!email || !platform || !symbol || !tpPrice || !slPrice) {
      return res.status(400).json({ error: 'Missing required query parameters: email, platform, symbol, tpPrice, slPrice' });
    }
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT api, secret, apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user || !user.apiLink || !user.api || !user.secret) {
        return res.status(404).json({ error: 'User not found or missing API credentials' });
      }
      const response = await axios.get(`${user.apiLink}/tpsl`, {
        params: {
          platform,
          symbol,
          tpPrice,
          slPrice,
          api: user.api,
          secret: user.secret
        }
      });
      res.json(response.data);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error in tpsl endpoint:`, error.message);
      res.status(500).json({ error: 'Error processing request', message: error.message });
    }
  },
  '/positions': async (req, res) => {
    const { email, platform } = req.decrypted;
    if (!email || !platform) {
      return res.status(400).json({ error: 'Missing required query parameters: email, platform' });
    }
    try {
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT api, secret, apiLink FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user || !user.apiLink || !user.api || !user.secret) {
        return res.status(404).json({ error: 'User not found or missing API credentials' });
      }
      const response = await axios.get(`${user.apiLink}/positions`, {
        params: {
          platform,
          api: user.api,
          secret: user.secret
        }
      });
      res.json(response.data);
    } catch (error) {
      console.error(`Worker ${process.pid} - Error in positions endpoint:`, error.message);
      res.status(500).json({ error: 'Error processing request', message: error.message });
    }
  },
  '/get-user-image': [mockAuth, async (req, res) => {
    try {
      const email = req.user.id;
      const user = await new Promise((resolve, reject) => {
        db.get(`SELECT id FROM users WHERE email = ?`, [email], (err, row) => {
          if (err) reject(err);
          else resolve(row);
        });
      });
      if (!user) {
        return res.json(null);
      }
      const images = await Image.getImagesByUser(user.id);
      const latestImage = images[0];
      if (!latestImage) {
        return res.json(null);
      }
      const imageBase64 = latestImage.image_data.toString('base64');
      res.json({
        success: true,
        image: {
          id: latestImage.id,
          user_id: latestImage.user_id,
          filename: latestImage.filename,
          mime_type: latestImage.mime_type,
          image_data: `data:${latestImage.mime_type};base64,${imageBase64}`,
          size: latestImage.size,
          description: latestImage.description,
          created_at: latestImage.created_at
        }
      });
    } catch (error) {
      console.error(`Worker ${process.pid} - Error retrieving user image:`, error);
      res.status(500).json({ success: false, error: 'Failed to retrieve image', message: error.message });
    }
  }]
};

  const postRouteHandlers = {
    '/save-image': [mockAuth, upload.single('image'), async (req, res) => {
      try {
        const { description } = req.body;
        const email = req.user.id;
    
        if (!req.file) {
          return res.status(400).json({ success: false, error: 'No image file provided' });
        }
    
        const user = await new Promise((resolve, reject) => {
          db.get(`SELECT id FROM users WHERE email = ?`, [email], (err, row) => {
            if (err) reject(err);
            else resolve(row);
          });
        });
    
        if (!user) {
          return res.status(404).json({ success: false, error: 'User not found' });
        }
    
        const imageData = {
          user_id: user.id,
          filename: req.file.originalname,
          mime_type: req.file.mimetype,
          image_data: req.file.buffer,
          size: req.file.size,
          description: description || 'Profile picture',
          created_at: new Date().toISOString()
        };
    
        const savedImage = await Image.saveImage(imageData);
        const imageBase64 = savedImage.image_data.toString('base64');
        res.json({
          success: true,
          image: {
            id: savedImage.id,
            user_id: savedImage.user_id,
            filename: savedImage.filename,
            mime_type: savedImage.mime_type,
            image_data: `data:${savedImage.mime_type};base64,${imageBase64}`,
            size: savedImage.size,
            description: savedImage.description,
            created_at: savedImage.created_at
          }
        });
      } catch (error) {
        console.error(`Worker ${process.pid} - Error saving image:`, error);
        res.status(500).json({ success: false, error: 'Failed to save image', message: error.message });
      }
    }],
    '/update-image': [mockAuth, upload.single('image'), async (req, res) => {
      try {
        const { image_id, description } = req.body;
        const email = req.user.id;
    
        if (!image_id) {
          return res.status(400).json({ success: false, error: 'Image ID is required' });
        }
    
        const user = await new Promise((resolve, reject) => {
          db.get(`SELECT id FROM users WHERE email = ?`, [email], (err, row) => {
            if (err) reject(err);
            else resolve(row);
          });
        });
    
        if (!user) {
          return res.status(404).json({ success: false, error: 'User not found' });
        }
    
        const existingImage = await Image.getImageById(image_id);
        if (!existingImage) {
          return res.status(404).json({ success: false, error: 'Image not found' });
        }
        if (existingImage.user_id !== user.id) {
          return res.status(403).json({ success: false, error: 'Unauthorized: Image does not belong to user' });
        }
    
        const updateData = {
          user_id: user.id,
          description: description || existingImage.description,
          created_at: new Date().toISOString()
        };
    
        if (req.file) {
          updateData.filename = req.file.originalname;
          updateData.mime_type = req.file.mimetype;
          updateData.image_data = req.file.buffer;
          updateData.size = req.file.size;
        } else {
          updateData.filename = existingImage.filename;
          updateData.mime_type = existingImage.mime_type;
          updateData.image_data = existingImage.image_data;
          updateData.size = existingImage.size;
        }
    
        await Image.deleteImage(image_id, user.id);
        const updatedImage = await Image.saveImage(updateData);
    
        const imageBase64 = updatedImage.image_data.toString('base64');
        res.json({
          success: true,
          image: {
            id: updatedImage.id,
            user_id: updatedImage.user_id,
            filename: updatedImage.filename,
            mime_type: updatedImage.mime_type,
            image_data: `data:${updatedImage.mime_type};base64,${imageBase64}`,
            size: updatedImage.size,
            description: updatedImage.description,
            created_at: updatedImage.created_at
          }
        });
      } catch (error) {
        console.error(`Worker ${process.pid} - Error updating image:`, error);
        res.status(500).json({ success: false, error: 'Failed to update image', message: error.message });
      }
    }]
  };

  app.get('/*', async (req, res) => {
    const handler = routeHandlers[req.decryptedPath];
    if (handler) {
      if (Array.isArray(handler)) {
        let index = 0;
        const next = () => {
          index++;
          if (index < handler.length) {
            handler[index](req, res, next);
          }
        };
        handler[0](req, res, next);
      } else {
        await handler(req, res);
      }
    } else {
      console.error(`Worker ${process.pid} - GET Endpoint not found: ${req.decryptedPath}`);
      res.status(404).json({ error: 'Endpoint not found' });
    }
  });

  app.post('/*', async (req, res) => {
    const handler = postRouteHandlers[req.decryptedPath];
    if (handler) {
      if (Array.isArray(handler)) {
        let index = 0;
        const next = () => {
          index++;
          if (index < handler.length) {
            handler[index](req, res, next);
          }
        };
        handler[0](req, res, next);
      } else {
        await handler(req, res);
      }
    } else {
      console.error(`Worker ${process.pid} - POST Endpoint not found: ${req.decryptedPath}`);
      res.status(404).json({ error: 'Endpoint not found' });
    }
  });

  // Initialize database and start server for each worker
  // Initialize database and start HTTPS server for each worker
initializeDatabase()
  .then(() => {
    const sslOptions = {
      key: fs.readFileSync(path.join(__dirname, "./src/certs/key.pem")),
      cert: fs.readFileSync(path.join(__dirname, "./src/certs/cert.pem")),
    };

    https.createServer(sslOptions, app).listen(PORT, () => {
      console.log(
        `Worker ${process.pid} - HTTPS running on https://localhost:${PORT}`
      );
    });
  })
  .catch((err) => {
    console.error(`Worker ${process.pid} - Failed to initialize database:`, err);
    process.exit(1);
  });

}
