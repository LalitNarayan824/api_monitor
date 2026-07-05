//mongodb connector

import mongoose from "mongoose";
import config from "./index";
import logger from "./logger";

/**
 *
 * mongoDb connection manager
 */

class MongoConnection {
    constructor() {
        if (MongoConnection.instance) {
            return MongoConnection.instance;
        }

        this.connection = null;
        MongoConnection.instance = this;
    }

    /**
     * Connects to MongoDB
     * @returns {Promise<mongoose.Connection>}
     */
    async connect() {
        try {
            if (this.connection) {
                logger.info("MongoDb already connected");
                return this.connection;
            }

            await mongoose.connect(config.mongo.uri, {
                dbName: config.mongo.dbName,
            });

            logger.info(`MongoDB connected: ${config.mongo.uri}`);

            this.connection = mongoose.connection;

            this.connection.on("error", (err) => {
                logger.error(`MongoDB connection error: ${err}`);
            });

            this.connection.on("disconnected", () => {
                logger.info("MongoDB disconnected");
            });

            return this.connection;
        } catch (error) {
            logger.error(`MongoDB connection error: ${error}`);
            throw error;
        }
    }

    /**
     * this helps to disconnect the active mongodb connection
     */
    async disconnect() {
        try {
            if (this.connection) {
                await mongoose.disconnect();
                this.connection = null;
                logger.info("MongoDB disconnected");
            }
        } catch (error) {
            logger.error(`MongoDB disconnection error: ${error}`);
            throw error;
        }
    }

    /**
     * this helps to get the active mongodb connection
     * @returns {mongoose.Connection}
     */
    getConnection() {
        return this.connection;
    }
}

// export default MongoConnection;

// Export a single instance
const mongoInstance = new MongoConnection();
export default mongoInstance;
