require "spec_helper"

RSpec.describe RubySnowflake::Client do
  let(:client) do
    described_class.new("https://blah.snowflake", "MYPEMKEY", "MYORG", "ACCOUNT", "USER", "MyWarehouse", "MyDb",
                        default_role: "MY_ROLE", query_timeout: 120, http_retries: 0)
  end
  let(:connection) { instance_double(RubySnowflake::Client::HttpConnectionWrapper) }
  let(:pool) { instance_double(ConnectionPool) }
  let(:requests) { [] }
  let(:responses) { [] }
  let(:result_body) do
    {
      "statementHandle" => "handle-1",
      "resultSetMetaData" => {
        "partitionInfo" => [{}],
        "rowType" => [{ "name" => "ID", "type" => "fixed", "scale" => 0, "precision" => 38 }],
      },
      "data" => [["1"], ["2"]],
    }
  end

  def response(code, body = {})
    instance_double(Net::HTTPResponse, code: code, body: body.to_json)
  end

  before do
    allow(client).to receive(:connection_pool).and_return(pool)
    allow(pool).to receive(:with) { |&block| block.call(connection) }
    allow(client.instance_variable_get(:@key_pair_jwt_auth_manager)).to receive(:jwt_token).and_return("token")
    allow(connection).to receive(:request) do |request|
      requests << request
      responses.shift
    end
  end

  describe "#submit" do
    before { responses << response("202", { "statementHandle" => "handle-1" }) }

    it "starts the statement asynchronously and returns its handle" do
      handle = client.submit("SELECT 1", bindings: { "1" => { "type" => "FIXED", "value" => "1" } }, request_id: "req-1")

      expect(handle).to eq("handle-1")
      request = requests.first
      expect(request).to be_a(Net::HTTP::Post)
      expect(request.path).to eq("/api/v2/statements?requestId=req-1&async=true")
      expect(JSON.parse(request.body)).to include(
        "statement" => "SELECT 1",
        "warehouse" => "MYWAREHOUSE",
        "database" => "MYDB",
        "role" => "MY_ROLE",
        "timeout" => 120,
        "bindings" => { "1" => { "type" => "FIXED", "value" => "1" } }
      )
    end

    it "generates a request id when none is given" do
      client.submit("SELECT 1")

      expect(requests.first.path).to match(%r{\A/api/v2/statements\?requestId=[0-9a-f-]{36}&async=true\z})
    end

    it "asks Snowflake to dedupe a resubmit by request id" do
      client.submit("SELECT 1", request_id: "req-1", resubmit: true)

      expect(requests.first.path).to eq("/api/v2/statements?requestId=req-1&async=true&retry=true")
    end

    it "sends a per-statement timeout for Snowflake to enforce" do
      client.submit("SELECT 1", query_timeout: 7200)

      expect(JSON.parse(requests.first.body)["timeout"]).to eq(7200)
    end

    it "wraps errors with the request body" do
      responses.replace([response("422", { "message" => "SQL compilation error" })])

      expect { client.submit("SELECT nope") }.to raise_error(RubySnowflake::SnowflakeQueryExecutionError) do |error|
        expect(error.message).to include("422")
        expect(error.request_body).to include("statement" => "SELECT nope")
      end
    end
  end

  describe "#statement_result" do
    it "returns nil while the statement is still running" do
      responses << response("202", { "statementHandle" => "handle-1" })

      expect(client.statement_result("handle-1")).to be_nil
      expect(requests.first).to be_a(Net::HTTP::Get)
      expect(requests.first.path).to eq("/api/v2/statements/handle-1")
    end

    it "returns the result once the statement has finished" do
      responses << response("200", result_body)

      expect(client.statement_result("handle-1").map(&:to_h)).to eq([{ "id" => 1 }, { "id" => 2 }])
    end

    it "returns a streaming result when asked" do
      responses << response("200", result_body)

      result = client.statement_result("handle-1", streaming: true)

      expect(result).to be_a(RubySnowflake::StreamingResult)
      expect(result.map(&:to_h)).to eq([{ "id" => 1 }, { "id" => 2 }])
    end

    it "raises when the statement failed" do
      responses << response("422", { "message" => "Statement failed" })

      expect { client.statement_result("handle-1") }.to raise_error(RubySnowflake::BadResponseError, /422/)
    end
  end

  describe "#query" do
    it "still sends the same statement request and waits for the result" do
      responses << response("200", result_body)

      result = client.query("SELECT 1", schema: "my_schema", parameters: { "QUERY_TAG" => "tag" })

      expect(result.map(&:to_h)).to eq([{ "id" => 1 }, { "id" => 2 }])
      expect(requests.first.path).to match(%r{\A/api/v2/statements\?requestId=[0-9a-f-]{36}&async=false\z})
      expect(JSON.parse(requests.first.body)).to eq(
        "warehouse" => "MYWAREHOUSE",
        "schema" => "MY_SCHEMA",
        "database" => "MYDB",
        "statement" => "SELECT 1",
        "bindings" => nil,
        "role" => "MY_ROLE",
        "timeout" => 120,
        "parameters" => { "QUERY_TAG" => "tag" }
      )
    end
  end

  describe "#cancel" do
    it "cancels the statement" do
      responses << response("200", { "message" => "successfully canceled" })

      expect(client.cancel("handle-1")).to be(true)
      expect(requests.first).to be_a(Net::HTTP::Post)
      expect(requests.first.path).to eq("/api/v2/statements/handle-1/cancel")
    end
  end
end
