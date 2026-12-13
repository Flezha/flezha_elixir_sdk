defmodule Flezha.SDK.Routed do
  @moduledoc """
  One request of a routed call end: the `relay` and entry `channel` it goes
  to, the `key` that chooses a partition group's member, and the `value`,
  which is all the call sends.
  """

  alias Flezha.SDK.Error

  @enforce_keys [:relay, :channel, :value]
  defstruct [:relay, :channel, :value, key: nil]

  @type t :: %__MODULE__{
          relay: String.t(),
          channel: String.t(),
          value: term(),
          key: String.t() | nil
        }

  @doc """
  The request a model's tool call names: the entry of `callable` (as
  `Flezha.SDK.Ctx.callable/1` gives it) called `name`, its `arguments` split
  into relay, key and value as the MCP endpoint splits them. A name
  `callable` does not hold is `{:error, %Flezha.SDK.Error{}}` with the code
  `relay.not_allowed`.
  """
  @spec from_tool([map()], String.t(), map()) :: {:ok, t()} | {:error, Error.t()}
  def from_tool(callable, name, arguments) when is_list(callable) and is_map(arguments) do
    case Enum.find(callable, &(&1["name"] == name)) do
      nil ->
        only = callable |> Enum.map(& &1["factory"]) |> Enum.uniq() |> Enum.join(", ")
        {:error, Error.new("relay.not_allowed", target: name, only: only)}

      entry ->
        {route, rest} = Map.split(arguments, ["relay", "key"])
        value = if entry["argument"], do: rest[entry["argument"]], else: rest

        {:ok,
         %__MODULE__{
           relay: text(route["relay"]) || "",
           channel: entry["channel"],
           value: value,
           key: text(route["key"])
         }}
    end
  end

  defp text(value) when is_binary(value), do: value
  defp text(_value), do: nil
end
