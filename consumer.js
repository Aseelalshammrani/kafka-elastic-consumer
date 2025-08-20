require('dotenv').config()
const { Kafka } = require("kafkajs")
const express = require('express')
const { Client } = require("@elastic/elasticsearch")

const app = express()
const PORT = process.env.PORT || 3000

const logMessage = (level, message, data='') =>{
    console.log(`[${level}] ${message}`, data)
}

const kafka = new Kafka({
    clientId: process.env.KAFKA_CLIENT_ID,
    brokers: [process.env.KAFKA_BROKER],
    sasl: {
        mechanism: process.env.KAFKA_MECHANISM, 
        username: process.env.KAFKA_USERNAME, 
        password: process.env.KAFKA_PASSWORD, 
      },
      retry: {
        retries: 10,
        initialRetryTime: 300,
        maxRetryTime: 30000,
        multiplier: 2,
        restartOnFailure: async () => true
      }
})

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP })


const esClient = new Client({
    node: process.env.ELASTICSEARCH_NODE,
    auth :{
        apiKey: process.env.ELASTICSEARCH_API_KEY
    }
})

const startConsumer = async () =>{
    try{
        await consumer.connect();
        logMessage('INFO', `Connected to Kafka, subscribing to topic: ${process.env.KAFKA_TOPIC}`)

        await consumer.subscribe({ topic: process.env.KAFKA_TOPIC , fromBeginning: true})
        logMessage('INFO',` Listening for messages on topic: ${process.env.KAFKA_TOPIC}`)

        await consumer.run({
            eachMessage: async({ topic , partition, message }) =>{
                const msgValue = message.value.toString()
                logMessage('DEBUG',`Received message from Kafka topic: ${topic}`, { partition, message: msgValue })

                try{
                    const data = JSON.parse(msgValue)

                    await esClient.index({
                        index: process.env.ELASTICSEARCH_INDEX_TEMPLATE,
                        id: data.transactionId,
                        body: data
                    })
                    logMessage('INFO','Indexed message to Elasticsearch',{ data })
                }catch(error){
                    logMessage('ERROR',"Error processing message from Kafka", {error: error.message})
                }
            }
            
        })
    }catch(error){
        logMessage('ERROR','Consumer failed to start',{ error: error.message })
    }
}

const stopConsumer = async() =>{
    try{
        await consumer.disconnect()
        logMessage('INFO', 'Kafka Consumer Stopped')
    }catch(error){
        logMessage('ERROR', 'Failed to stop consumer', { error: error.message })
    }
}

app.get('/',(req,res) =>{
    res.send('Kafka-Elastic Consumer API is running.')
})

app.post('/start',async(req,res) =>{
    await startConsumer()
    res.send('Kafka Consumer started.')
})

app.post('/stop',async (req,res) =>{
    await stopConsumer()
    res.send('Kafka Consumer stopped.')
})

app.listen(PORT, () =>{
    logMessage('INFO', `Server is running on port ${PORT}`)
})

