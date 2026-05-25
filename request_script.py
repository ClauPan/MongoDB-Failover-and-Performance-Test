from flask import Flask, request, jsonify
from pymongo import MongoClient
from pymongo.errors import PyMongoError, DuplicateKeyError

app = Flask(__name__)

client = MongoClient(
    "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0",
    serverSelectionTimeoutMS=5000
)
db = client["imdbdb"]
shows_collection = db["shows"]

shows_collection.create_index("showid", unique=True)

REQUIRED_CREATE_FIELDS = {"showid", "title", "type"}
ALL_FIELDS = {
    "showid", "title", "type", "releaseyear", "endyear",
    "duration", "genres", "cast", "imdbrating", "numvotes",
    "popularityrank", "isadult", "url"
}


def serialize_show(show):
    doc = {k: v for k, v in show.items() if k != "_id"}
    doc["_id"] = str(show["_id"])
    return doc


def validate_types(data):
    """Return an error string if any field has the wrong type, else None."""
    int_fields = {"releaseyear", "endyear", "numvotes", "popularityrank", "isadult"}
    float_fields = {"imdbrating"}
    str_fields = {"showid", "title", "type", "duration", "genres", "cast", "url"}

    for field in int_fields:
        if field in data and data[field] is not None:
            try:
                data[field] = int(data[field])
            except (ValueError, TypeError):
                return f"'{field}' must be an integer."

    for field in float_fields:
        if field in data and data[field] is not None:
            try:
                data[field] = float(data[field])
            except (ValueError, TypeError):
                return f"'{field}' must be a number."

    for field in str_fields:
        if field in data and data[field] is not None:
            if not isinstance(data[field], str):
                return f"'{field}' must be a string."

    return None


# ---------------------------------------------------------------------------
# GET /shows           
# GET /shows/<showid>
# ---------------------------------------------------------------------------

@app.route("/shows", methods=["GET"])
def get_shows():
    query = {}
    if request.args.get("type"):
        query["type"] = request.args["type"]
    if request.args.get("title"):
        query["title"] = {"$regex": request.args["title"], "$options": "i"}
    if request.args.get("genre"):
        query["genres"] = {"$regex": request.args["genre"], "$options": "i"}

    try:
        shows = list(shows_collection.find(query))
        return jsonify([serialize_show(s) for s in shows]), 200
    except PyMongoError as e:
        return jsonify({"error": str(e)}), 500


@app.route("/shows/<showid>", methods=["GET"])
def get_show(showid):
    try:
        show = shows_collection.find_one({"showid": showid})
        if show is None:
            return jsonify({"error": f"Show '{showid}' not found."}), 404
        return jsonify(serialize_show(show)), 200
    except PyMongoError as e:
        return jsonify({"error": str(e)}), 500


# ---------------------------------------------------------------------------
# POST /shows
# ---------------------------------------------------------------------------

@app.route("/shows", methods=["POST"])
def create_show():
    data = request.get_json(silent=True)
    if not data:
        return jsonify({"error": "Request body must be valid JSON."}), 400

    missing = REQUIRED_CREATE_FIELDS - data.keys()
    if missing:
        return jsonify({"error": f"Missing required fields: {sorted(missing)}"}), 400

    unknown = set(data.keys()) - ALL_FIELDS
    if unknown:
        return jsonify({"error": f"Unknown fields: {sorted(unknown)}"}), 400

    err = validate_types(data)
    if err:
        return jsonify({"error": err}), 400

    try:
        result = shows_collection.insert_one(data)
        return jsonify({"_id": str(result.inserted_id), "message": "Show created"}), 201
    except DuplicateKeyError:
        return jsonify({"error": f"A show with showid '{data['showid']}' already exists."}), 409
    except PyMongoError as e:
        return jsonify({"error": str(e)}), 500


# ---------------------------------------------------------------------------
# PUT /shows/<showid> 
# ---------------------------------------------------------------------------

@app.route("/shows/<showid>", methods=["PUT"])
def update_show(showid):
    data = request.get_json(silent=True)
    if not data:
        return jsonify({"error": "Request body must be valid JSON."}), 400

    # Prevent changing the showid to something else via the body
    data.pop("showid", None)

    unknown = set(data.keys()) - ALL_FIELDS
    if unknown:
        return jsonify({"error": f"Unknown fields: {sorted(unknown)}"}), 400

    if not data:
        return jsonify({"error": "No updatable fields provided."}), 400

    err = validate_types(data)
    if err:
        return jsonify({"error": err}), 400

    try:
        result = shows_collection.update_one(
            {"showid": showid},
            {"$set": data}
        )
        if result.matched_count == 0:
            return jsonify({"error": f"Show '{showid}' not found."}), 404
        return jsonify({"message": "Show updated"}), 200
    except PyMongoError as e:
        return jsonify({"error": str(e)}), 500


# ---------------------------------------------------------------------------
# DELETE /shows/<showid> 
# ---------------------------------------------------------------------------

@app.route("/shows/<showid>", methods=["DELETE"])
def delete_show(showid):
    try:
        result = shows_collection.delete_one({"showid": showid})
        if result.deleted_count == 0:
            return jsonify({"error": f"Show '{showid}' not found."}), 404
        return jsonify({"message": "Show deleted"}), 200
    except PyMongoError as e:
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)

