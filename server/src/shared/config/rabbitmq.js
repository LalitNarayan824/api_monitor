// rabbitmq connector

import amqp from "amqplib";
import config from "./index";
import logger from "./logger";


/**
 * 
 * rabbitmq connection manager
 */
class RabbitMQConnection {
    constructor() {
        

        this.channel = null;
		this.connection = null;
		this.isConnecting = false;
        
    }

	/**
	 * helps connect to rabbitmq
	 *  
	 */
	async connect(){
		if(this.channel){
			return this.channel;
		}

		if(this.isConnecting){
			await new Promise((resolve)=>{
				const checkInterval = setInterval(()=>{
					if(!this.isConnecting){
						clearInterval(checkInterval);
						resolve();
					}
				},100);
				
			})

			return this.channel
		}

		try {
			this.isConnecting = true;

			logger.info("Connecting to RabbitMQ", config.rabbitmq.url);
			this.connection = await amqp.connect(config.rabbitmq.url);
			this.channel = await this.connection.createChannel();

			// Creating key | Queue name
			const dlqName = `${config.rabbitmq.queue}.dlq`;

			//DL queue
			await this.channel.assertQueue(dlqName, {
				durable: true,
			});

			// Normal queue
			await this.channel.assertQueue(config.rabbitmq.queue, {
				durable: true,
				arguments: {
					"x-dead-letter-exchange": "",
					"x-dead-letter-routing-key": dlqName
				}
			});

			logger.info("RabbitMQ connected , queue:", config.rabbitmq.queue);

			this.connection.on("close" , ()=>{
				logger.warn('RabbitMQ connection closed');
				this.connection = null;
				this.channel = null;
			})

			this.connection.on("error" , (err)=>{
				logger.error(`RabbitMQ connection error: ${err}`);
				this.connection = null;
				this.channel = null;
			})





			this.isConnecting = false;
			return this.channel;
		} catch (error) {
			this.isConnecting = false;
			logger.error(`RabbitMQ connection error: ${error}`);
			throw error;
		}
	}

	/**
	 * 
	 * return the active channel
	 */
	getChannel(){
		 return this.channel
	}

	/**
	 * gives status of the connection
	 * 
	 */
	getStatus(){
		if(!this.connect || !this.channel){
			return "disconnected"
		}
		if(this.connect.closing) return "closing"
		return "connected"
	}

	/**
	 * closes the active connection
	 */
	async close(){
		try {
			if(this.channel){
				await this.channel.close();
				this.channel = null;
				logger.info("RabbitMQ channel closed");
			}

			if(this.connection){
				await this.connection.close();
				this.connection = null;
				logger.info("RabbitMQ connection closed");
			}
		} catch (error) {
			logger.error(`RabbitMQ disconnection error: ${error}`);
		}
	}

}

export default new RabbitMQConnection();
