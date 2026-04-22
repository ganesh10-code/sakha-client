const path = require('path');
require('dotenv').config({ path: path.join(__dirname, '..', '.env') });

const mongoose = require('mongoose');
const bcrypt = require('bcryptjs');

const MONGO_URI =
  process.env.MONGO_URI || 'mongodb://127.0.0.1:27017/visakha_local';

const userSchema = new mongoose.Schema({}, { strict: false });
const User = mongoose.model('User', userSchema, 'users');

const USERS = [
  {
    email: 'admin@test.com',
    username: 'admin',
    name: 'Admin User',
    password: 'admin1234',
    role: 'ADMIN',
  },
  {
    email: 'user1@test.com',
    username: 'user1',
    name: 'Test User 1',
    password: 'user12345',
    role: 'USER',
  },
  {
    email: 'user2@test.com',
    username: 'user2',
    name: 'Test User 2',
    password: 'user12345',
    role: 'USER',
  },
  {
    email: 'user3@test.com',
    username: 'user3',
    name: 'Test User 3',
    password: 'user12345',
    role: 'USER',
  },
];

async function main() {
  await mongoose.connect(MONGO_URI);
  console.log('✅ Mongo connected');

  for (const u of USERS) {
    const exists = await User.findOne({ email: u.email });

    if (exists) {
      console.log(`⚠️ Exists: ${u.email}`);
      continue;
    }

    const hash = await bcrypt.hash(u.password, 10);

    await User.create({
      email: u.email,
      username: u.username,
      name: u.name,
      password: hash,
      provider: 'local',
      role: u.role,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    console.log(`✅ Created ${u.email}`);
  }

  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});