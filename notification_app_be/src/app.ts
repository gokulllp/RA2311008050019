import * as express from "express";
import * as dotenv from "dotenv";
import * as cors from "cors";
import routes from "./routes/notification.route";

dotenv.config();

const app = express();

app.use(cors());
app.use(express.json());

app.use("/api", routes);

app.get("/", (req, res) => {
  res.send("Backend Running ✅");
});

app.listen(process.env.PORT, () => {
  console.log(`Server running on port ${process.env.PORT}`);
});