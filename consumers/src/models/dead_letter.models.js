import mongoose from "mongoose";

const deadLetterSchema = new mongoose.Schema({
    topic: String,
    partition: Number,
    offset: String,
    key: String,
    headers: mongoose.Schema.Types.Mixed,
    payload: mongoose.Schema.Types.Mixed,
    errorReason: String,
    failedAt: { type: Date, default: Date.now },
})

export const DeadLetter = mongoose.model("DeadLetter", deadLetterSchema)

