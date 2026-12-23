import { MAX_COMPARED_BONDS } from "../domain/treasury-bonds-query";
import { MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";

/** The style of each compared bond, in order. Every one is as wide as the chosen bond's. */
export const BOND_LINE_STYLES = Array.from({ length: MAX_COMPARED_BONDS }, (_, place) => rateLineStyle(place, MAIN_LINE_WIDTH));
