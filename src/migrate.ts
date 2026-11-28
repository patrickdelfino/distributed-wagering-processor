import 'reflect-metadata';
import { database } from './database';

await database.initialize();
try {
  if (process.argv.includes('down')) await database.undoLastMigration();
  else await database.runMigrations();
} finally {
  await database.destroy();
}
