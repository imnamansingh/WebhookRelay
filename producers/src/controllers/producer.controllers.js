import producer from "../utils/kafkaProducer.js"

const handleWebhooks = async (req, res, next) => {

    const topic = "webhooks"

    try {

        const payload = {
            headers: req.headers,
            body: req.body,
            receivedAt: new Date().toISOString()
        };
        await producer.send({
            topic,
            messages: [
                {
                    key: req.headers['x-event-id'],
                    headers: {
                        'received-at': new Date().toISOString()
                    },
                    value: JSON.stringify(payload),
                },
            ],
        });

        console.log(`Webhook has been sent to kafka topic: ${topic}`)

        return res.status(200).json({ status: 'queued' })

    } catch (error) {
        console.log(`Error while handling webhook for topic: ${topic}`)
        next(error);
    }
}

const handleFailedWebhooks = async (req, res, next) => {

    const {
            topicName,
            key,
            headers,
            webhook    
        } = req.body
    
    const topic =
        typeof topicName === "string" && topicName.length > 0
            ? topicName
            : "webhooks-retry-60s";

    const kafkaHeaders = Object.fromEntries(
        Object.entries(req.body.headers ?? {}).map(([name, value]) => {
            if (Buffer.isBuffer(value)) {
                return [name, value];
            }

            if (value && typeof value === "object" && value.type === "Buffer" && Array.isArray(value.data)) {
                return [name, Buffer.from(value.data)];
            }

            return [name, Buffer.from(typeof value === "string" ? value : String(value ?? ""))]
        })
    );

    kafkaHeaders["x-retry-count"] =
        req.headers["x-retry-count"] !== undefined
            ? Buffer.from(String(req.headers["x-retry-count"]))
            : Buffer.from("2");

    try {

        const payload = {
            headers: req.headers,
            body: webhook,
            receivedAt: new Date().toISOString(),
        };

        let kafkaKey = null;
        if (Buffer.isBuffer(key)) {
            kafkaKey = key;
        } else if (typeof key === "string" || typeof key === "number") {
            kafkaKey = String(key);
        } else if (key && typeof key === "object" && key.type === "Buffer" && Array.isArray(key.data)) {
            kafkaKey = Buffer.from(key.data);
        }

        for (const [name, value] of Object.entries(kafkaHeaders)) {
            if (!Buffer.isBuffer(value) && typeof value !== "string") {
                throw new TypeError(`Invalid Kafka header value for "${name}"`);
            }
        }

        await producer.send({
            topic,
            messages: [
                {
                    key: kafkaKey,
                    headers: kafkaHeaders,
                    value: JSON.stringify(payload),
                },
            ],
        });

        console.log(`Failed webhook has been sent to kafka topic: ${topic}`)

        return res.status(200).json({ status: 'queued' })
        
    } catch (error) {
        console.log(`Error while handling failed webhook for topic:  ${topic}`)
        next(error)
    }
}

export {
    handleWebhooks,
    handleFailedWebhooks
}