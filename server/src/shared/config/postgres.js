// postgres connector

import pg from "pg";
import config from "./index";
import logger from "./logger";

const { Pool } = pg;

/**
 * 
 * postgres connection manager
 */

class PostgresConnection {

    constructor() {
        if (PostgresConnection.instance) {
            return PostgresConnection.instance;
        }

        this.pool = null; // connection pool
        PostgresConnection.instance = this;
    }

    /**
     * connects to pool and returns it
     * @returns 
     */
    getPool() {
        if (!this.pool) {
            this.pool = new Pool({
                host: config.postgres.host,
                port: config.postgres.port,
                user: config.postgres.user,
                password: config.postgres.password,
                database: config.postgres.database,
                max: 20,
                idleTimeoutMillis: 30000,
                connectionTimeoutMillis: 2000,
            });

            this.pool.on("error", (err) => {
                logger.error(`Postgres connection error: ${err}`);
            });

            logger.info("PG Pool Created");
        }
        return this.pool;
    }

    /**
     * tests the connection of the pool
     */
    async testConnection() {
        try {
            const pool = this.getPool();
            const client = await pool.connect();
            const result = await client.query("SELECT NOW()");
            client.release();

            logger.info(`Postgres connected: ${result.rows[0].now}`);
        } catch (error) {
            logger.error(`Postgres connection error: ${error}`);
            throw error;
        }
    }

    /**
     * executes a query
     * @param {string} text 
     * @param {array} params
     */
    async query(text , params){
        const pool = getPool();
        const start = Date.now();
        try {
            const result = await pool.query(text, params);
            const duration = Date.now() - start;
            logger.debug('Executed query' , {text , duration , rows : result.rowCount});
            return result;
        } catch (error) {
            logger.error(`Postgres query error: ${error}`);
            throw error;
        }
    }

    /**
     * closes the active pool connection
     */
    async close(){
        if(this.pool){
            await this.pool.end();
            this.pool = null;
            logger.info("PG Pool Closed");
        }
    }
}

// returns a single pg Instance
const pgInstance = new PostgresConnection();
export default pgInstance;